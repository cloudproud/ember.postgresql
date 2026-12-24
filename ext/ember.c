/*
 * ember: the PostgreSQL sensor. Maps each top-level statement a client runs onto a `db` event as it completes,
 * and each connection attempt onto a `db_session` event. Submits them to a standalone worker or the agent's
 * cluster socket, never waiting in a backend.
 * Loaded through shared_preload_libraries only.
 */
#include "postgres.h"

#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <time.h>

#include "access/htup_details.h"
#include "access/xact.h"
#include "common/pg_prng.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "funcapi.h"
#include "libpq/auth.h"
#include "libpq/hba.h"
#include "libpq/libpq-be.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "tcop/cmdtag.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "ember_db.h"

#if PG_VERSION_NUM >= 180000
PG_MODULE_MAGIC_EXT(.name = "ember", .version = "1.0");
#else
PG_MODULE_MAGIC;
#endif

#if PG_VERSION_NUM < 160000
extern PGDLLEXPORT void _PG_init(void);
#endif

PG_FUNCTION_INFO_V1(ember_stats);
PGDLLEXPORT void ember_worker_main(Datum arg);

/* The largest datagram a sensor sends. */
#define MAX_SUBMISSION 196608
/* The largest ember.capture_limit: a statement prefix plus the rest of the event always fits a submission. */
#define CAPTURE_MAX 131072
/* Level-0 optimizable statements between their ExecutorStart and ExecutorEnd (open protocol portals). */
#define SLOTS 16

enum { ENCODING_PAIRS = 1, ENCODING_POSTGRESQL = 7 };
enum { ORIGIN_CLIENT = 0, ORIGIN_SERVICE = 1 };

/* ---- settings and counters ------------------------------------------------------------------------------------ */

static char *socket_path;
static char *key_file;
static char *cluster_node;
static char *addresses;
static char *api_url;
static char *redact;
static char *identity_key_file;
static bool standalone;
/* An unnamed socketpair inherited across fork: no filesystem permissions, pathname, key or thread in a backend. */
static int queue[2] = {-1, -1};
static volatile sig_atomic_t stopping;
static int capture_limit = 65536;
static bool enabled = true;

/* Counters of the whole server, in shared memory: submissions sent and dropped, and the last drop log. */
typedef struct
{
	pg_atomic_uint64 sent;
	pg_atomic_uint64 dropped;
	pg_atomic_uint64 logged_at;
	pg_atomic_uint64 logged_dropped;
} EmberShared;

static EmberShared *shared;

/* ---- backend state -------------------------------------------------------------------------------------------- */

static int sock = -1;
static unsigned char buf[MAX_SUBMISSION];
/* Executor and utility nesting: statements run at depth 0 are the client's own (functions run theirs deeper). */
static int nesting;
/* Inside emit_log_hook or a transaction's abort: nothing may log. */
static bool in_emit;
/* This connection attempt's db_session event was handled (sent, or not reported). */
static bool session_done;
static pg_prng_state prng;
static bool prng_seeded;
/* The session role (session_user) by name, looked up at statement starts when it changed; InvalidOid: none yet. */
static Oid principal_role = InvalidOid;
static char principal_name[NAMEDATALEN];

/* A client statement: its text (a span of the source text, which outlives it) and start in Unix ms. */
typedef struct
{
	const char *text;
	size_t len;
	int64 start;
} Statement;

typedef struct
{
	QueryDesc *qd;				/* NULL: free */
	Statement st;
	uint64 rows;				/* of every ExecutorRun so far: es_processed is the last one's only */
	SubTransactionId subid;		/* the subtransaction whose abort ends the portal */
} Slot;

static Slot slots[SLOTS];

/* The client statement running now (between a level-0 hook's entry and return), which an error ends. */
static struct
{
	bool active;
	Statement st;
	Slot *slot;
} cur;

static shmem_request_hook_type prev_shmem_request;
static shmem_startup_hook_type prev_shmem_startup;
static ExecutorStart_hook_type prev_ExecutorStart;
static ExecutorRun_hook_type prev_ExecutorRun;
static ExecutorFinish_hook_type prev_ExecutorFinish;
static ExecutorEnd_hook_type prev_ExecutorEnd;
static ProcessUtility_hook_type prev_ProcessUtility;
static ClientAuthentication_hook_type prev_ClientAuthentication;
static emit_log_hook_type prev_emit_log;

/* ---- protobuf writer ------------------------------------------------------------------------------------------ */

/* A submission being encoded into buf. `over` is set once it no longer fits; nothing is written after that. */
typedef struct
{
	unsigned char *b;
	size_t n;
	bool over;
} ew;

static bool
w_room(ew *w, size_t len)
{
	if (w->over || len > MAX_SUBMISSION - w->n)
	{
		w->over = true;
		return false;
	}
	return true;
}

static void
w_raw(ew *w, const void *p, size_t len)
{
	if (w_room(w, len))
	{
		memcpy(w->b + w->n, p, len);
		w->n += len;
	}
}

static size_t
varint_put(unsigned char *t, uint64 v)
{
	size_t i = 0;

	while (v > 0x7f)
	{
		t[i++] = (unsigned char) (v | 0x80);
		v >>= 7;
	}
	t[i++] = (unsigned char) v;
	return i;
}

static void
w_varint(ew *w, uint64 v)
{
	unsigned char t[10];

	w_raw(w, t, varint_put(t, v));
}

static void
w_tag(ew *w, uint32 field, int wire)
{
	w_varint(w, (uint64) field << 3 | wire);
}

static void
w_uint(ew *w, uint32 field, uint64 v)
{
	if (v)
	{
		w_tag(w, field, 0);
		w_varint(w, v);
	}
}

/* Opens an embedded message: its length is reserved in 3 bytes (MAX_SUBMISSION < 2^21) and fixed by w_close. */
static size_t
w_open(ew *w, uint32 field)
{
	size_t at;

	w_tag(w, field, 2);
	at = w->n;
	w_raw(w, "\0\0\0", 3);
	return at;
}

static void
w_close(ew *w, size_t at)
{
	size_t len;
	size_t vn;
	unsigned char t[10];

	if (w->over)
		return;
	len = w->n - at - 3;
	vn = varint_put(t, len);
	memmove(w->b + at + vn, w->b + at + 3, len);
	memcpy(w->b + at, t, vn);
	w->n = at + vn + len;
}

static void
w_bytes(ew *w, uint32 field, const char *p, size_t len)
{
	if (len)
	{
		w_tag(w, field, 2);
		w_varint(w, len);
		w_raw(w, p, len);
	}
}

/* Length of the valid UTF-8 sequence at s, or 0 when its first byte starts none (as Go's utf8.DecodeRune). */
static size_t
utf8_seq(const unsigned char *s, size_t n)
{
	unsigned char c = s[0];
	unsigned char lo = 0x80;
	unsigned char hi = 0xbf;
	size_t len;
	size_t i;

	if (c < 0x80)
		return 1;
	else if (c >= 0xc2 && c <= 0xdf)
		len = 2;
	else if (c >= 0xe0 && c <= 0xef)
	{
		len = 3;
		if (c == 0xe0)
			lo = 0xa0;
		else if (c == 0xed)
			hi = 0x9f;
	}
	else if (c >= 0xf0 && c <= 0xf4)
	{
		len = 4;
		if (c == 0xf0)
			lo = 0x90;
		else if (c == 0xf4)
			hi = 0x8f;
	}
	else
		return 0;
	if (n < len || s[1] < lo || s[1] > hi)
		return 0;
	for (i = 2; i < len; i++)
	{
		if (s[i] < 0x80 || s[i] > 0xbf)
			return 0;
	}
	return len;
}

/* Writes a string field, each byte that is not part of valid UTF-8 replaced by U+FFFD. */
static void
w_str(ew *w, uint32 field, const char *str, size_t len)
{
	const unsigned char *s = (const unsigned char *) str;
	size_t out = 0;
	size_t i;
	size_t k;
	unsigned char *d;

	if (!len)
		return;
	for (i = 0; i < len;)
	{
		k = utf8_seq(s + i, len - i);
		out += k ? k : 3;
		i += k ? k : 1;
	}
	w_tag(w, field, 2);
	w_varint(w, out);
	if (!w_room(w, out))
		return;
	d = w->b + w->n;
	for (i = 0; i < len;)
	{
		k = utf8_seq(s + i, len - i);
		if (!k)
		{
			*d++ = 0xef;
			*d++ = 0xbf;
			*d++ = 0xbd;
			i++;
		}
		else
		{
			memcpy(d, s + i, k);
			d += k;
			i += k;
		}
	}
	w->n += out;
}

/* A NUL-terminated string field; NULL and empty write nothing. */
static void
w_zstr(ew *w, uint32 field, const char *s)
{
	if (s)
		w_str(w, field, s, strlen(s));
}

static void
w_keyvalue(ew *w, uint32 field, const char *key, const char *value)
{
	size_t at = w_open(w, field);

	w_zstr(w, 1, key);
	w_zstr(w, 2, value);
	w_close(w, at);
}

/* A KeyValue of a Part's pairs; an empty or NULL value writes no pair. */
static void
w_pair(ew *w, const char *key, const char *value)
{
	if (value && *value)
		w_keyvalue(w, 4, key, value);
}

/* Starts a Part: name, encoding and origin. */
static size_t
w_part(ew *w, const char *name, int encoding, int origin)
{
	size_t at = w_open(w, 9);

	w_zstr(w, 1, name);
	w_uint(w, 3, (uint64) encoding);
	w_uint(w, 8, (uint64) origin);
	return at;
}

/* ---- event fields --------------------------------------------------------------------------------------------- */

static int64
now_ms(void)
{
	struct timeval tv;

	gettimeofday(&tv, NULL);
	return (int64) tv.tv_sec * 1000 + tv.tv_usec / 1000;
}

/* A random UUIDv4 in canonical form, from this backend's generator (seeded once from strong randomness). */
static void
new_id(char out[37])
{
	static const char hex[] = "0123456789abcdef";
	unsigned char u[16];
	uint64 r[2];
	int i;
	int o = 0;

	if (!prng_seeded)
	{
		if (!pg_prng_strong_seed(&prng))
			pg_prng_seed(&prng, (uint64) now_ms() ^ ((uint64) MyProcPid << 32));
		prng_seeded = true;
	}
	r[0] = pg_prng_uint64(&prng);
	r[1] = pg_prng_uint64(&prng);
	memcpy(u, r, sizeof u);
	u[6] = (u[6] & 0x0f) | 0x40;
	u[8] = (u[8] & 0x3f) | 0x80;
	for (i = 0; i < 16; i++)
	{
		if (i == 4 || i == 6 || i == 8 || i == 10)
			out[o++] = '-';
		out[o++] = hex[u[i] >> 4];
		out[o++] = hex[u[i] & 15];
	}
	out[36] = 0;
}

/* The canonical text form of an IPv6 address (Go netip.Addr.String: RFC 5952). */
static void
format_ip6(const unsigned char *a, char *out)
{
	unsigned g[8];
	int zs = 0;
	int ze = 0;
	int i;
	int j;

	for (i = 0; i < 8; i++)
		g[i] = (unsigned) a[2 * i] << 8 | a[2 * i + 1];
	for (i = 0; i < 8; i++)
	{
		j = i;
		while (j < 8 && !g[j])
			j++;
		if (j - i >= 2 && j - i > ze - zs)
		{
			zs = i;
			ze = j;
		}
	}
	for (i = 0; i < 8; i++)
	{
		if (ze > zs && i == zs)
		{
			*out++ = ':';
			*out++ = ':';
			i = ze;
			if (i >= 8)
				break;
		}
		else if (i > 0)
			*out++ = ':';
		out += sprintf(out, "%x", g[i]);
	}
	*out = 0;
}

/* Event.client_address: the client's IP address in canonical text (IPv4-mapped as IPv4); unix sockets: none. */
static void
w_client(ew *w, const Port *port)
{
	char text[64];
	const unsigned char *a;

	if (!port)
		return;
	if (port->raddr.addr.ss_family == AF_INET)
	{
		a = (const unsigned char *) &((const struct sockaddr_in *) &port->raddr.addr)->sin_addr;
		snprintf(text, sizeof text, "%u.%u.%u.%u", a[0], a[1], a[2], a[3]);
	}
	else if (port->raddr.addr.ss_family == AF_INET6)
	{
		a = (const unsigned char *) &((const struct sockaddr_in6 *) &port->raddr.addr)->sin6_addr;
		if (!memcmp(a, "\0\0\0\0\0\0\0\0\0\0\xff\xff", 12))
			snprintf(text, sizeof text, "%u.%u.%u.%u", a[12], a[13], a[14], a[15]);
		else
			format_ip6(a, text);
	}
	else
		return;
	w_zstr(w, 10, text);
}

/* Starts a submission of an event: the version byte, the Submission's `event` field, id, ts and source. */
static size_t
w_event(ew *w, int64 ts, const char *source)
{
	char id[37];
	size_t at;

	w->b = buf;
	w->n = 0;
	w->over = false;
	w_raw(w, "\x01", 1);
	at = w_open(w, 1);
	new_id(id);
	w_zstr(w, 1, id);
	w_uint(w, 2, (uint64) ts);
	w_zstr(w, 6, source);
	return at;
}

/* Event.connection: the backend's pid is the connection's id (pg_backend_pid()). */
static void
w_connection(ew *w)
{
	size_t at = w_open(w, 14);

	w_uint(w, 1, (uint64) MyProcPid);
	w_close(w, at);
}

/* ---- submission ----------------------------------------------------------------------------------------------- */

/*
 * Counts a dropped submission; logs to the server log only, at most once a minute for the whole server, with the
 * drops since the last log. Inside emit_log_hook and a transaction's abort it only counts.
 */
static void
drop(const char *why)
{
	uint64 dropped;
	uint64 before;
	uint64 last;
	uint64 now = (uint64) time(NULL);

	if (!shared)
		return;
	dropped = pg_atomic_add_fetch_u64(&shared->dropped, 1);
	if (in_emit)
		return;
	last = pg_atomic_read_u64(&shared->logged_at);
	if (now - last < 60 || !pg_atomic_compare_exchange_u64(&shared->logged_at, &last, now))
		return;
	before = pg_atomic_exchange_u64(&shared->logged_dropped, dropped);
	ereport(LOG_SERVER_ONLY,
			(errmsg("ember: dropped %llu submissions to %s since the last report: %s",
					(unsigned long long) (dropped - before), standalone ? "standalone sender" :
					(socket_path ? socket_path : ""), why),
			 errhidestmt(true)));
}

/* Sends the submission without blocking; a missing, refusing or full socket drops it (counted). */
static void
submit(ew *w)
{
	struct sockaddr_un addr;
	size_t plen = socket_path ? strlen(socket_path) : 0;

	if (w->over)
	{
		drop("submission too large");
		return;
	}
	if (standalone)
	{
		if (queue[0] < 0)
			drop("no sender queue");
		else if (send(queue[0], w->b, w->n, MSG_DONTWAIT | MSG_NOSIGNAL) != (ssize_t) w->n)
			drop(strerror(errno));
		else if (shared)
			pg_atomic_fetch_add_u64(&shared->sent, 1);
		return;
	}
	if (!plen || plen >= sizeof addr.sun_path)
	{
		drop("invalid socket path");
		return;
	}
	if (sock < 0)
	{
		sock = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
		if (sock < 0)
		{
			drop(strerror(errno));
			return;
		}
	}
	memset(&addr, 0, sizeof addr);
	addr.sun_family = AF_UNIX;
	memcpy(addr.sun_path, socket_path, plen);
	if (sendto(sock, w->b, w->n, MSG_DONTWAIT, (struct sockaddr *) &addr, sizeof addr) != (ssize_t) w->n)
	{
		drop(strerror(errno));
		return;
	}
	if (shared)
		pg_atomic_fetch_add_u64(&shared->sent, 1);
}

/* The session role's name: looked up at statement starts; before the first, the role the session authenticated as. */
static const char *
session_principal(void)
{
	if (OidIsValid(principal_role))
		return principal_name;
	return MyProcPort ? MyProcPort->user_name : NULL;
}

/* Looks up session_user's name when it changed (SET SESSION AUTHORIZATION); only inside a running transaction. */
static void
refresh_principal(void)
{
	Oid role;
	char *name;

	if (!IsTransactionState())
		return;
	role = GetSessionUserId();
	if (role == principal_role || !OidIsValid(role))
		return;
	name = GetUserNameFromId(role, true);
	if (!name)
		return;
	strlcpy(principal_name, name, sizeof principal_name);
	pfree(name);
	principal_role = role;
}

/*
 * Submits a `db` event: the statement text cut to ember.capture_limit, the result (`error`: SQLSTATE or `0`, `rows`
 * when known) and the session's program (application_name).
 */
static void
submit_statement(const Statement *st, const char *error, bool has_rows, uint64 rows)
{
	ew w;
	size_t ev;
	size_t part;
	size_t take = Min(st->len, (size_t) capture_limit);
	char num[24];

	ev = w_event(&w, st->start, "db");
	part = w_part(&w, "query", ENCODING_POSTGRESQL, ORIGIN_CLIENT);
	w_bytes(&w, 5, st->text, take);
	w_uint(&w, 6, take < st->len);
	w_uint(&w, 7, st->len);
	w_close(&w, part);
	part = w_part(&w, "result", ENCODING_PAIRS, ORIGIN_SERVICE);
	w_pair(&w, "error", error);
	if (has_rows)
	{
		snprintf(num, sizeof num, "%llu", (unsigned long long) rows);
		w_pair(&w, "rows", num);
	}
	w_close(&w, part);
	if (application_name && *application_name)
	{
		part = w_part(&w, "session", ENCODING_PAIRS, ORIGIN_CLIENT);
		w_pair(&w, "program", application_name);
		w_close(&w, part);
	}
	w_client(&w, MyProcPort);
	w_zstr(&w, 11, session_principal());
	w_connection(&w);
	if (MyProcPort)
		w_zstr(&w, 18, MyProcPort->database_name);
	w_close(&w, ev);
	submit(&w);
}

/*
 * Submits a `db_session` event of the connection attempt: what the client sent (user, database, program), the
 * result (`error`: SQLSTATE or `0`, `method`: the pg_hba.conf method when one was chosen), and the principal when it
 * authenticated.
 */
static void
submit_session(const Port *port, const char *error, bool authenticated)
{
	ew w;
	size_t ev;
	size_t part;

	ev = w_event(&w, now_ms(), "db_session");
	w_keyvalue(&w, 19, "event", "connect");
	part = w_part(&w, "session", ENCODING_PAIRS, ORIGIN_CLIENT);
	w_pair(&w, "user", port->user_name);
	w_pair(&w, "database", port->database_name);
	w_pair(&w, "program", port->application_name);
	w_close(&w, part);
	part = w_part(&w, "result", ENCODING_PAIRS, ORIGIN_SERVICE);
	w_pair(&w, "error", error);
	if (port->hba)
		w_pair(&w, "method", hba_authname(port->hba->auth_method));
	w_close(&w, part);
	w_client(&w, port);
	if (authenticated)
		w_zstr(&w, 11, port->user_name);
	w_connection(&w);
	w_close(&w, ev);
	submit(&w);
}

/* ---- statements ----------------------------------------------------------------------------------------------- */

/* Statements of client backends only: not parallel workers, autovacuum, WAL senders or background workers. */
static inline bool
tracking(void)
{
	return enabled && MyBackendType == B_BACKEND;
}

/* The text is the client's query (simple protocol) or prepared statement (extended protocol) being processed. */
static bool
client_statement(const char *text)
{
	return text && debug_query_string && (text == debug_query_string || strcmp(text, debug_query_string) == 0);
}

static inline bool
is_space(char c)
{
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
}

/* The statement's span of the source text (location -1: all; length 0: the rest), without surrounding whitespace. */
static Statement
statement(const char *text, int location, int len, int64 start)
{
	Statement st;
	size_t n;

	if (location > 0)
		text += location;
	n = len > 0 ? (size_t) len : strlen(text);
	while (n > 0 && is_space(text[0]))
	{
		text++;
		n--;
	}
	while (n > 0 && is_space(text[n - 1]))
		n--;
	st.text = text;
	st.len = n;
	st.start = start;
	return st;
}

static Slot *
slot_of(const QueryDesc *qd)
{
	int i;

	for (i = 0; i < SLOTS; i++)
	{
		if (slots[i].qd == qd)
			return &slots[i];
	}
	return NULL;
}

static void
run(const Statement *st, Slot *slot)
{
	cur.active = true;
	cur.st = *st;
	cur.slot = slot;
}

static void
ember_ExecutorStart(QueryDesc *qd, int eflags)
{
	bool top = nesting == 0 && tracking() && client_statement(qd->sourceText);
	Statement st = {0};
	Slot *slot;

	if (top)
	{
		refresh_principal();
		st = statement(qd->sourceText, qd->plannedstmt->stmt_location, qd->plannedstmt->stmt_len, now_ms());
		run(&st, NULL);
	}
	if (prev_ExecutorStart)
		prev_ExecutorStart(qd, eflags);
	else
		standard_ExecutorStart(qd, eflags);
	if (!top)
		return;
	cur.active = false;
	slot = slot_of(NULL);
	if (!slot)
	{
		drop("too many open statements");
		return;
	}
	slot->qd = qd;
	slot->st = st;
	slot->rows = 0;
	slot->subid = GetCurrentSubTransactionId();
}

#if PG_VERSION_NUM >= 180000
static void
ember_ExecutorRun(QueryDesc *qd, ScanDirection direction, uint64 count)
#else
static void
ember_ExecutorRun(QueryDesc *qd, ScanDirection direction, uint64 count, bool execute_once)
#endif
{
	Slot *volatile slot = nesting == 0 ? slot_of(qd) : NULL;

	if (slot)
		run(&slot->st, slot);
	nesting++;
	PG_TRY();
	{
#if PG_VERSION_NUM >= 180000
		if (prev_ExecutorRun)
			prev_ExecutorRun(qd, direction, count);
		else
			standard_ExecutorRun(qd, direction, count);
#else
		if (prev_ExecutorRun)
			prev_ExecutorRun(qd, direction, count, execute_once);
		else
			standard_ExecutorRun(qd, direction, count, execute_once);
#endif
	}
	PG_FINALLY();
	{
		nesting--;
	}
	PG_END_TRY();
	if (slot)
	{
		slot->rows += qd->estate->es_processed;
		cur.active = false;
	}
}

static void
ember_ExecutorFinish(QueryDesc *qd)
{
	Slot *volatile slot = nesting == 0 ? slot_of(qd) : NULL;

	if (slot)
		run(&slot->st, slot);
	nesting++;
	PG_TRY();
	{
		if (prev_ExecutorFinish)
			prev_ExecutorFinish(qd);
		else
			standard_ExecutorFinish(qd);
	}
	PG_FINALLY();
	{
		nesting--;
	}
	PG_END_TRY();
	if (slot)
		cur.active = false;
}

/* A tracked statement completes here: rows are those it returned or changed. */
static void
ember_ExecutorEnd(QueryDesc *qd)
{
	Slot *slot = slot_of(qd);
	Statement st = {0};
	uint64 rows = 0;

	if (slot)
	{
		st = slot->st;
		rows = slot->rows;
		run(&st, slot);
	}
	if (prev_ExecutorEnd)
		prev_ExecutorEnd(qd);
	else
		standard_ExecutorEnd(qd);
	if (!slot)
		return;
	cur.active = false;
	slot->qd = NULL;
	if (enabled)
		submit_statement(&st, "0", true, rows);
}

static void
ember_ProcessUtility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context,
					 ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	volatile bool top = nesting == 0 && context == PROCESS_UTILITY_TOPLEVEL && tracking() &&
		client_statement(queryString);
	Statement st = {0};

	if (top)
	{
		refresh_principal();
		st = statement(queryString, pstmt->stmt_location, pstmt->stmt_len, now_ms());
		run(&st, NULL);
	}
	nesting++;
	PG_TRY();
	{
		if (prev_ProcessUtility)
			prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		nesting--;
	}
	PG_END_TRY();
	if (!top)
		return;
	cur.active = false;
	submit_statement(&st, "0", qc && command_tag_display_rowcount(qc->commandTag), qc ? qc->nprocessed : 0);
}

/* A Unix ms time of a TimestampTz. */
static int64
timestamptz_ms(TimestampTz t)
{
	return t / 1000 + (int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY * 1000;
}

/*
 * Errors reach the server log here, once, after any handler had its chance (EmitErrorReport): an ERROR or FATAL ends
 * the client statement running now as failed; without one (syntax and analysis errors, errors outside the executor)
 * the client's query string is the statement. A FATAL while the connection authenticates (pg_hba.conf rejections,
 * startup failures) is its failed db_session, unless ClientAuthentication_hook handled the attempt.
 */
static void
ember_emit_log(ErrorData *edata)
{
	Statement st;

	if (edata->elevel >= ERROR && edata->elevel <= FATAL && !in_emit)
	{
		in_emit = true;
		if (ClientAuthInProgress)
		{
			if (edata->elevel == FATAL && enabled && !session_done && MyProcPort)
				submit_session(MyProcPort, unpack_sql_state(edata->sqlerrcode), false);
			session_done = true;
		}
		else if (tracking() && cur.active)
		{
			if (cur.slot)
				cur.slot->qd = NULL;
			cur.active = false;
			submit_statement(&cur.st, unpack_sql_state(edata->sqlerrcode), false, 0);
		}
		else if (tracking() && debug_query_string)
		{
			st = statement(debug_query_string, -1, 0, timestamptz_ms(GetCurrentStatementStartTimestamp()));
			submit_statement(&st, unpack_sql_state(edata->sqlerrcode), false, 0);
		}
		in_emit = false;
	}
	if (prev_emit_log)
		prev_emit_log(edata);
}

/*
 * An abort ends the portals of the (sub)transaction (InvalidSubTransactionId: all) without ExecutorEnd: reports what
 * they ran before it. The callbacks come before the portals' memory, which holds the statement texts, is freed.
 */
static void
abort_slots(SubTransactionId subid)
{
	int i;

	/* the statement that failed is not one of them, even when its error never reached emit_log_hook */
	if (nesting == 0)
	{
		if (cur.active && cur.slot)
			cur.slot->qd = NULL;
		cur.active = false;
	}
	in_emit = true;
	for (i = 0; i < SLOTS; i++)
	{
		if (!slots[i].qd || (subid != InvalidSubTransactionId && slots[i].subid != subid))
			continue;
		slots[i].qd = NULL;
		if (enabled)
			submit_statement(&slots[i].st, "0", true, slots[i].rows);
	}
	in_emit = false;
}

/* The end of a top-level transaction (not one a procedure or utility ends inside a statement) ends every portal. */
static void
ember_xact(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_ABORT)
		abort_slots(InvalidSubTransactionId);
	else if (nesting == 0 && (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PREPARE))
	{
		memset(slots, 0, sizeof slots);
		cur.active = false;
	}
}

static void
ember_subxact(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	int i;

	if (event == SUBXACT_EVENT_ABORT_SUB)
		abort_slots(mySubid);
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		for (i = 0; i < SLOTS; i++)
		{
			if (slots[i].subid == mySubid)
				slots[i].subid = parentSubid;
		}
	}
}

/* ---- sessions ------------------------------------------------------------------------------------------------- */

/*
 * Each authentication's outcome; the error is the SQLSTATE the server answers with (auth_failed): 28P01 for
 * password methods, 28000 otherwise. A client that hung up during authentication (psql asking for a password) made
 * no attempt and is not reported.
 */
static void
ember_ClientAuthentication(Port *port, int status)
{
	if (enabled && status != STATUS_EOF)
	{
		bool password = port->hba && (port->hba->auth_method == uaPassword || port->hba->auth_method == uaMD5 ||
									  port->hba->auth_method == uaSCRAM);

		submit_session(port, status == STATUS_OK ? "0" : password ? "28P01" : "28000", status == STATUS_OK);
	}
	session_done = true;
	if (prev_ClientAuthentication)
		prev_ClientAuthentication(port, status);
}

/* ---- shared memory and ember_stats() -------------------------------------------------------------------------- */

static void
ember_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(MAXALIGN(sizeof(EmberShared)));
}

static void
ember_shmem_startup(void)
{
	bool found;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	shared = ShmemInitStruct("ember", sizeof(EmberShared), &found);
	if (!found)
	{
		pg_atomic_init_u64(&shared->sent, 0);
		pg_atomic_init_u64(&shared->dropped, 0);
		pg_atomic_init_u64(&shared->logged_at, 0);
		pg_atomic_init_u64(&shared->logged_dropped, 0);
	}
	LWLockRelease(AddinShmemInitLock);
}

/* ember_stats(OUT sent bigint, OUT dropped bigint): the server's submissions since it started (CREATE EXTENSION). */
Datum
ember_stats(PG_FUNCTION_ARGS)
{
	TupleDesc tupdesc;
	Datum values[2];
	bool nulls[2] = {false, false};

	if (!shared)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("ember must be loaded via shared_preload_libraries")));
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	values[0] = Int64GetDatum((int64) pg_atomic_read_u64(&shared->sent));
	values[1] = Int64GetDatum((int64) pg_atomic_read_u64(&shared->dropped));
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/* Only this background worker starts threads and reads credentials. The postmaster and the client backends
 * stay single-threaded, including authentication failures reported inside emit_log_hook. */
static void
stop_worker(SIGNAL_ARGS)
{
	int saved_errno = errno;

	stopping = true;
	SetLatch(MyLatch);
	errno = saved_errno;
}

void
ember_worker_main(Datum arg)
{
	EmberNative api;
	void *sender;

	pqsignal(SIGTERM, stop_worker);
	if (!ember_load(&api))
	{
		ereport(LOG_SERVER_ONLY, (errmsg("ember: standalone sender library unavailable")));
		proc_exit(1);
	}
	sender = api.postgres_redacting(key_file, cluster_node, addresses, api_url, redact, identity_key_file, queue[1]);
	if (!sender)
	{
		dlclose(api.lib);
		ereport(LOG_SERVER_ONLY,
				(errmsg("ember: cannot start standalone sender"),
				 errhint("Check ember.key_file, ember.node, ember.addresses, ember.api_url, ember.redact and "
						 "ember.identity_key_file.")));
		proc_exit(1);
	}
	BackgroundWorkerUnblockSignals();
	while (!stopping)
	{
		int rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_POSTMASTER_DEATH, 0, PG_WAIT_EXTENSION);

		ResetLatch(MyLatch);
		if (rc & WL_POSTMASTER_DEATH)
			proc_exit(1);
	}
	api.stop(sender);
	dlclose(api.lib);
	proc_exit(0);
}

static void
register_sender(void)
{
	BackgroundWorker worker;

	if (socketpair(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, queue) != 0)
	{
		ereport(LOG_SERVER_ONLY, (errmsg("ember: cannot create standalone sender queue: %m")));
		return;
	}
	memset(&worker, 0, sizeof worker);
	strlcpy(worker.bgw_name, "ember sender", BGW_MAXLEN);
	strlcpy(worker.bgw_type, "ember sender", BGW_MAXLEN);
	strlcpy(worker.bgw_library_name, "ember", BGW_MAXLEN);
	strlcpy(worker.bgw_function_name, "ember_worker_main", BGW_MAXLEN);
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_PostmasterStart;
	worker.bgw_restart_time = 10;
	RegisterBackgroundWorker(&worker);
}

void
_PG_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		return;

	DefineCustomStringVariable("ember.socket",
							   "The agent's cluster socket the sensor submits to.",
							   NULL, &socket_path, "/run/ember/ember.sock", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.key_file",
							   "Standalone sender's connection key file.",
							   NULL, &key_file, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.node",
							   "Standalone database cluster name.",
							   NULL, &cluster_node, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.addresses",
							   "Comma-separated server addresses for standalone enrollment.",
							   NULL, &addresses, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.api_url",
							   "Standalone sender's edge API URL, replacing the connection key's.",
							   NULL, &api_url, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.redact",
							   "Standalone sender's redaction rules, separated by commas or whitespace.",
							   NULL, &redact, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("ember.identity_key_file",
							   "File of the standalone sender's key that pseudonymizes identities.",
							   NULL, &identity_key_file, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomIntVariable("ember.capture_limit",
							"Bytes of each statement's text captured.",
							NULL, &capture_limit, 65536, 0, CAPTURE_MAX, PGC_SIGHUP, GUC_UNIT_BYTE, NULL, NULL, NULL);
	DefineCustomBoolVariable("ember.enabled",
							 "Submits statements and sessions.",
							 NULL, &enabled, true, PGC_SIGHUP, 0, NULL, NULL, NULL);
	MarkGUCPrefixReserved("ember");
	/* Redaction settings too: they never reach an agent, so without a key nothing is sent rather than sent without them. */
	standalone = *key_file || *cluster_node || *addresses || *api_url || *redact || *identity_key_file;
	if (standalone)
		register_sender();

	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = ember_shmem_request;
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = ember_shmem_startup;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = ember_ExecutorStart;
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = ember_ExecutorRun;
	prev_ExecutorFinish = ExecutorFinish_hook;
	ExecutorFinish_hook = ember_ExecutorFinish;
	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = ember_ExecutorEnd;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = ember_ProcessUtility;
	prev_ClientAuthentication = ClientAuthentication_hook;
	ClientAuthentication_hook = ember_ClientAuthentication;
	prev_emit_log = emit_log_hook;
	emit_log_hook = ember_emit_log;
	RegisterXactCallback(ember_xact, NULL);
	RegisterSubXactCallback(ember_subxact, NULL);
}
