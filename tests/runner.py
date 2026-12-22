"""Runs proto/vectors/db-postgresql.json (its `description` states the format) and the failure modes against the
sensor in a fresh cluster, with `ember listen` on the sensor's socket. Run as root by tests/run.sh."""

import base64
import json
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import time
import zlib

from psycopg import pq

from sensor import MARKER, standalone

SOCKET = "/run/ember/ember.sock"
OUT = "/tmp/ember-listen.jsonl"
PGDATA = "/tmp/pgdata"
PGLOG = "/tmp/postgresql.log"
UNIX_DIR = "/var/run/postgresql"
UUID4 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

failures = 0
listener = None
read_at = 0
# Backend pids whose submissions belong to the runner, not a vector (setup and control connections).
ignored = set()


def fail(name, why):
    global failures
    failures += 1
    print(f"FAIL {name}\n      {why}", flush=True)


def ok(name):
    print(f"ok   {name}", flush=True)


def as_postgres(*cmd):
    subprocess.run(["gosu", "postgres", *cmd], check=True, stdout=subprocess.DEVNULL)


# ---- the listener -----------------------------------------------------------------------------------------------

def listen():
    global listener, read_at
    stop_listening()
    open(OUT, "w").close()
    read_at = 0
    listener = subprocess.Popen(["ember", "listen", SOCKET], stdout=open(OUT, "w"),
                                stderr=open("/tmp/ember-listen.err", "w"))
    for _ in range(100):
        if os.path.exists(SOCKET):
            return
        time.sleep(0.05)
    raise RuntimeError("ember listen did not bind " + SOCKET + ": " + open("/tmp/ember-listen.err").read())


def stop_listening():
    global listener
    if listener:
        listener.kill()
        listener.wait()
        listener = None
    if os.path.exists(SOCKET):
        os.unlink(SOCKET)


def submissions():
    """Submissions received since the last call, without those of ignored pids."""
    global read_at
    with open(OUT, "rb") as f:
        f.seek(read_at)
        data = f.read()
    end = data.rfind(b"\n") + 1
    read_at += end
    got = [json.loads(line) for line in data[:end].decode().splitlines() if line]
    return [s for s in got if pid_of(s) not in ignored]


def pid_of(submission):
    return int(submission.get("event", {}).get("connection", {}).get("serverId", "0"))


def collect(n, timeout=5.0):
    """At least n submissions (or what arrived within timeout), then any that follow within a short grace."""
    got = []
    deadline = time.time() + timeout
    while len(got) < n and time.time() < deadline:
        got += submissions()
        time.sleep(0.02)
    time.sleep(0.2)
    return got + submissions()


# ---- the server -------------------------------------------------------------------------------------------------

def conninfo(params):
    params = dict(params, sslmode="disable", gssencmode="disable")
    return " ".join(f"{k}='{v}'" for k, v in params.items()).encode()


def control(database="postgres", user="postgres"):
    conn = pq.PGconn.connect(conninfo({"host": UNIX_DIR, "user": user, "dbname": database}))
    if conn.status != pq.ConnStatus.OK:
        raise RuntimeError(conn.error_message.decode())
    ignored.add(conn.backend_pid)
    return conn


def exec_ok(conn, sql):
    res = conn.exec_(sql.encode())
    if res.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
        raise RuntimeError(f"{sql}: {conn.error_message.decode()}")
    return [[None if res.get_value(r, c) is None else res.get_value(r, c).decode() for c in range(res.nfields)]
            for r in range(res.ntuples)]


def initialize():
    as_postgres("initdb", "-D", PGDATA, "-U", "postgres", "--auth-local=trust", "--auth-host=scram-sha-256")
    with open(f"{PGDATA}/pg_hba.conf", "w") as f:
        f.write("local all all trust\n"
                "host all blocked 127.0.0.1/32 reject\n"
                "host all all 127.0.0.1/32 scram-sha-256\n")
    with open(f"{PGDATA}/postgresql.conf", "a") as f:
        f.write(f"listen_addresses = '127.0.0.1'\nunix_socket_directories = '{UNIX_DIR}'\n")
    conf = open(f"{PGDATA}/postgresql.conf").read()
    if "shared_preload_libraries = 'ember'" not in conf or f"ember.socket = '{SOCKET}'" not in conf:
        raise RuntimeError("initdb did not copy the settings install.sh wrote into postgresql.conf.sample")

def start_server():
    as_postgres("pg_ctl", "-D", PGDATA, "-l", PGLOG, "-w", "start")


def set_settings(conn, settings, reset=False):
    for name, value in settings.items():
        exec_ok(conn, f"ALTER SYSTEM RESET {name}" if reset else f"ALTER SYSTEM SET {name} = '{value}'")
    exec_ok(conn, "SELECT pg_reload_conf()")
    # The control backend reloads after the postmaster, so a backend forked from now on has the new settings.
    for _ in range(200):
        if all(setting == (boot if reset else settings[name]) for name, setting, boot in
               exec_ok(conn, "SELECT name, setting, boot_val FROM pg_settings WHERE name LIKE 'ember.%'")
               if name in settings):
            return
        time.sleep(0.02)
    raise RuntimeError(f"settings {settings} not applied")


# ---- comparison -------------------------------------------------------------------------------------------------

def camel(k):
    head, *rest = k.split("_")
    return head + "".join(p[:1].upper() + p[1:] for p in rest)


def canon(v, key=""):
    """Protojson with camelCase names, defaults dropped and 64-bit integers as strings, so equal messages are equal."""
    if isinstance(v, list):
        return [canon(x) for x in v]
    if not isinstance(v, dict):
        return v
    out = {}
    for k, x in v.items():
        k = camel(k)
        if k in ("ts", "size", "serverId") and isinstance(x, int):
            x = str(x)
        x = canon(x, k)
        if x in ("", False, None, [], {}, "ENCODING_UNSPECIFIED", "ORIGIN_CLIENT") or (
                k in ("ts", "size", "serverId") and x == "0"):
            continue
        out[k] = x
    return dict(sorted(out.items()))


def check_event(got, want, pid):
    """None when got matches want; `pid` is the session's backend pid (None: any non-zero one)."""
    got = canon(got)
    want = canon(want)
    if not got.get("ts"):
        return "event without ts"
    if not UUID4.match(got.get("id", "")):
        return "generated id is not a UUIDv4: " + got.get("id", "")
    server_id = int(got.get("connection", {}).get("serverId", "0"))
    if server_id == 0 or (pid is not None and server_id != pid):
        return f"connection.server_id {server_id}, want the backend pid {pid or '(non-zero)'}"
    for k in ("ts", "id", "connection"):
        got.pop(k, None)
        want.pop(k, None)
    g = json.dumps(got, ensure_ascii=False, sort_keys=True)
    w = json.dumps(want, ensure_ascii=False, sort_keys=True)
    return None if g == w else f"got  {g}\n      want {w}"


def describe(submission):
    """An event for a failure message, with its statement decoded."""
    ev = submission.get("event", submission)
    for part in ev.get("parts", []):
        if part.get("name") == "query":
            return f"{ev.get('source')} {base64.b64decode(part.get('data', '')).decode(errors='replace')!r}"
    return json.dumps(ev)


# ---- vectors ----------------------------------------------------------------------------------------------------

def run_step(conn, step):
    """None when the step ended as it must (failed with `error`, or succeeded)."""
    params = [p.encode() for p in step.get("params", [])]
    if "prepare" in step:
        res = conn.prepare(step["prepare"].encode(), step["sql"].encode())
    elif "execute" in step:
        res = conn.exec_prepared(step["execute"].encode(), params)
    elif "params" in step:
        res = conn.exec_params(step["sql"].encode(), params)
    else:
        res = conn.exec_(step["sql"].encode())
    code = res.error_field(pq.DiagnosticField.SQLSTATE)
    code = code.decode() if code else None
    if code != step.get("error"):
        return f"step {step}: SQLSTATE {code}, want {step.get('error')}: {conn.error_message.decode()}"
    return None


def run_session(name, s):
    submissions()
    conn = pq.PGconn.connect(conninfo(s["connect"]))
    pid = None
    try:
        if s.get("fails"):
            if conn.status == pq.ConnStatus.OK:
                return fail(name, "connection succeeded, want a failure")
        elif conn.status != pq.ConnStatus.OK:
            return fail(name, "connection failed: " + conn.error_message.decode())
        else:
            pid = conn.backend_pid
            for step in s.get("steps", []):
                why = run_step(conn, step)
                if why:
                    return fail(name, why)
    finally:
        conn.finish()
    got = collect(len(s["events"]))
    for i, want in enumerate(s["events"]):
        if i >= len(got):
            return fail(name, f"{len(got)} submissions, want {len(s['events'])}; missing: {describe(want)}")
        if "event" not in got[i]:
            return fail(name, f"submission {i} is not an event: {json.dumps(got[i])}")
        why = check_event(got[i]["event"], want, pid)
        if why:
            return fail(name, f"event {i}: {why}")
    if len(got) > len(s["events"]):
        return fail(name, "unexpected submissions: " + "; ".join(describe(g) for g in got[len(s["events"]):]))
    ok(name)


def run_vectors(path):
    doc = json.load(open(path))
    conns = {}
    for item in doc.get("setup", []):
        key = (item["database"], item["user"])
        if key not in conns:
            conns[key] = control(item["database"], item["user"])
        exec_ok(conns[key], item["sql"])
    for conn in conns.values():
        conn.finish()
    ctl = control()
    for v in doc["vectors"]:
        settings = v.get("settings", {})
        if settings:
            set_settings(ctl, settings)
        for i, s in enumerate(v["sessions"]):
            run_session(v["name"] + (f" [session {i + 1}]" if len(v["sessions"]) > 1 else ""), s)
        if settings:
            set_settings(ctl, settings, reset=True)
    ctl.finish()


# ---- portals ------------------------------------------------------------------------------------------------------

class Wire:
    """A raw protocol session (trust, unix socket): libpq cannot leave a portal suspended (Execute's row limit)."""

    def __init__(self, user):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(10)
        self.sock.connect(f"{UNIX_DIR}/.s.PGSQL.5432")
        body = struct.pack("!i", 196608) + f"user\0{user}\0database\0shop\0\0".encode()
        self.sock.sendall(struct.pack("!i", len(body) + 4) + body)
        self.file = self.sock.makefile("rb")
        self.ready()

    def send(self, kind, body=b""):
        self.sock.sendall(kind + struct.pack("!i", len(body) + 4) + body)

    def ready(self):
        """Reads up to ReadyForQuery; the SQLSTATE of an error among the answers, or None."""
        error = None
        while True:
            kind = self.file.read(1)
            body = self.file.read(struct.unpack("!i", self.file.read(4))[0] - 4)
            if kind == b"E":
                error = next(f[1:].decode() for f in body.split(b"\0") if f[:1] == b"C")
            elif kind == b"Z":
                return error

    def query(self, sql):
        self.send(b"Q", sql.encode() + b"\0")
        return self.ready()

    def fetch(self, sql, *limits):
        """Binds sql to the portal `p` and executes it once per row limit, leaving it open."""
        self.send(b"P", b"\0" + sql.encode() + b"\0\0\0")
        self.send(b"B", b"p\0\0" + struct.pack("!hhh", 0, 0, 0))
        for limit in limits:
            self.send(b"E", b"p\0" + struct.pack("!i", limit))
        self.send(b"S")
        return self.ready()

    def close(self):
        self.send(b"X")
        self.file.close()
        self.sock.close()


def outcomes(got):
    """(statement, error, rows) per `db` submission."""
    out = []
    for s in got:
        if s["event"]["source"] == "db":
            parts = {p["name"]: p for p in s["event"]["parts"]}
            result = {p["key"]: p["value"] for p in parts["result"]["pairs"]}
            out.append((base64.b64decode(parts["query"]["data"]).decode(), result["error"], result.get("rows")))
    return out


def run_portals():
    series = "SELECT * FROM generate_series(1, {})"

    def check(name, steps, want, user="shop"):
        submissions()
        session = Wire(user)
        try:
            errors = [e for e in (step(session) for step in steps) if e]
        finally:
            session.close()
        got = outcomes(collect(len(want) + 1))
        if got != want:
            fail(name, f"got  {got}\n      want {want} (errors {errors})")
        else:
            ok(name)

    begin, rollback = (lambda s: s.query("BEGIN")), (lambda s: s.query("ROLLBACK"))
    done = [("BEGIN", "0", None)]
    check("a portal fetched in batches is one event with all of its rows",
          [begin, lambda s: s.fetch(series.format(5), 2, 2, 2), lambda s: s.query("COMMIT")],
          done + [("COMMIT", "0", None), (series.format(5), "0", "5")])
    check("a portal still open when a later statement aborts the transaction is reported",
          [begin, lambda s: s.fetch(series.format(3), 0), lambda s: s.query("SELEC 1"), rollback],
          done + [("SELEC 1", "42601", None), (series.format(3), "0", "3"), ("ROLLBACK", "0", None)])
    # more savepoints than portals the sensor tracks at once, then a portal that ends normally
    check("a portal still open when its savepoint is rolled back is reported, and no longer tracked",
          [begin, *[step for i in range(1, 21) for step in (
              lambda s: s.query("SAVEPOINT a"), lambda s, i=i: s.fetch(series.format(i), 0),
              lambda s: s.query("ROLLBACK TO a"))],
           lambda s: s.fetch(series.format(30), 0), lambda s: s.query("COMMIT")],
          done + [event for i in range(1, 21) for event in (
              ("SAVEPOINT a", "0", None), ("ROLLBACK TO a", "0", None), (series.format(i), "0", str(i)))]
          + [("COMMIT", "0", None), (series.format(30), "0", "30")])
    check("a portal of a released savepoint belongs to the one around it",
          [begin, lambda s: s.query("SAVEPOINT a"), lambda s: s.query("SAVEPOINT b"),
           lambda s: s.fetch(series.format(3), 1), lambda s: s.query("RELEASE b"), lambda s: s.query("ROLLBACK TO a"),
           lambda s: s.query("COMMIT")],
          done + [("SAVEPOINT a", "0", None), ("SAVEPOINT b", "0", None), ("RELEASE b", "0", None),
                  ("ROLLBACK TO a", "0", None), (series.format(3), "0", "1"), ("COMMIT", "0", None)])
    check("a failing portal is reported once, as failed",
          [begin, lambda s: s.fetch("SELECT 1 / (3 - i) FROM generate_series(1, 5) i", 1, 0), rollback],
          done + [("SELECT 1 / (3 - i) FROM generate_series(1, 5) i", "22012", None), ("ROLLBACK", "0", None)])
    check("a failing portal whose error is not logged is not reported as successful",
          [lambda s: s.query("SET log_min_messages = fatal"), begin,
           lambda s: s.fetch("SELECT 1 / (3 - i) FROM generate_series(1, 5) i", 1, 0), rollback],
          [("SET log_min_messages = fatal", "0", None), *done, ("ROLLBACK", "0", None)], user="postgres")


# ---- failure modes ----------------------------------------------------------------------------------------------

def stats(conn):
    sent, dropped = exec_ok(conn, "SELECT sent, dropped FROM ember_stats()")[0]
    return int(sent), int(dropped)


def statements(n, sql="SELECT 1"):
    """Runs a session of n statements (and one failing one) over TCP; None when the server served it normally."""
    conn = pq.PGconn.connect(conninfo({"host": "127.0.0.1", "user": "shop", "password": "shop-secret",
                                       "dbname": "shop"}))
    try:
        if conn.status != pq.ConnStatus.OK:
            return "connection failed: " + conn.error_message.decode()
        for _ in range(n):
            if exec_ok(conn, sql) != [["1"]]:
                return f"{sql} answered differently"
        res = conn.exec_(b"SELECT 1 / 0")
        if res.error_field(pq.DiagnosticField.SQLSTATE) != b"22012":
            return "SELECT 1 / 0 did not fail with 22012"
    finally:
        conn.finish()
    return None


def run_failures():
    ctl = control("shop")
    exec_ok(ctl, "CREATE EXTENSION ember")

    name = "sessions cannot change the settings"
    for setting in ("ember.enabled = off", "ember.capture_limit = 1", "ember.socket = '/tmp/x'",
                    "ember.node = 'other'", "ember.key_file = '/tmp/key'", "ember.addresses = 'localhost:5432'",
                    "ember.api_url = 'http://127.0.0.1:9'"):
        res = ctl.exec_(f"SET {setting}".encode())
        if res.error_field(pq.DiagnosticField.SQLSTATE) not in (b"55P02", b"42501"):
            fail(name, f"SET {setting}: {ctl.error_message.decode() or 'accepted'}")
            break
    else:
        ok(name)

    name = "a missing socket: the server serves as before, the submissions are dropped, counted and logged"
    stop_listening()
    sent, dropped = stats(ctl)
    why = statements(5)
    sent2, dropped2 = stats(ctl)
    # the session (1), five statements, the failing one, and the ember_stats() call before (counted after it ran)
    if why:
        fail(name, why)
    elif dropped2 - dropped != 8 or sent2 != sent:
        fail(name, f"sent {sent}->{sent2}, dropped {dropped}->{dropped2}, want 8 more dropped and none sent")
    elif "ember: dropped" not in open(PGLOG).read():
        fail(name, "no drop logged in the server log")
    else:
        ok(name)

    name = "a full socket never blocks the server: the submissions are dropped"
    listen()
    os.kill(listener.pid, signal.SIGSTOP)
    _, dropped = stats(ctl)
    began = time.time()
    why = statements(3000)
    took = time.time() - began
    _, dropped2 = stats(ctl)
    os.kill(listener.pid, signal.SIGCONT)
    if why:
        fail(name, why)
    elif took > 30:
        fail(name, f"3000 statements took {took:.1f}s")
    elif dropped2 == dropped:
        fail(name, "nothing dropped")
    else:
        ok(name)

    name = "ember.enabled = off: nothing is submitted"
    listen()
    set_settings(ctl, {"ember.enabled": "off"})
    why = statements(3)
    got = collect(0)
    set_settings(ctl, {"ember.enabled": "off"}, reset=True)
    if why:
        fail(name, why)
    elif got:
        fail(name, "submitted: " + "; ".join(describe(g) for g in got))
    else:
        ok(name)

    name = "ember.enabled back on: submitting again"
    why = statements(1)
    got = collect(3)
    if why or len(got) != 3:
        fail(name, why or f"{len(got)} submissions, want 3")
    else:
        ok(name)
    ctl.finish()


def platform_url(path, replace):
    """Rewrites the connection key file to name `replace` as its platform_url and returns the URL it named."""
    with open(path) as f:
        prefix, body = f.read().strip().split("_", 1)
    msg = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))[:-4]
    # platform_url is field 1, written first; ember-receiver's URL fits a one-byte length.
    if msg[0] != 0x0a or msg[1] >= 0x80:
        raise RuntimeError("unexpected connection key layout")
    old = msg[2:2 + msg[1]].decode()
    msg = bytes([0x0a, len(replace)]) + replace.encode() + msg[2 + msg[1]:]
    # Without O_CREAT, which protected_regular refuses even root on another user's file in /tmp.
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_TRUNC), "w") as f:
        f.write(prefix + "_" + base64.urlsafe_b64encode(msg + zlib.crc32(msg).to_bytes(4, "big")).decode().rstrip("="))
    return old


def run_standalone(smoke):
    with standalone("postgres", "127.0.0.1:5432", smoke) as (key, node, addresses):
        config = f"{PGDATA}/postgresql.conf"
        with open(config, "a") as f:
            f.write("listen_addresses = ''\n")

        def install(api_url):
            subprocess.run(["/tmp/ember/install.sh", "--config", config, "--key-file", key, "--node", node,
                            "--addresses", addresses, *(["--api-url", api_url] if api_url else [])], check=True)

        if smoke:
            install(os.environ.get("EMBER_API_URL"))
        else:
            install("ftp://127.0.0.1")
            logged = os.path.getsize(PGLOG)
            start_server()
            try:
                for _ in range(200):
                    with open(PGLOG) as f:
                        f.seek(logged)
                        if "ember: cannot start standalone sender" in f.read():
                            break
                    time.sleep(0.05)
                else:
                    raise RuntimeError("an invalid ember.api_url did not keep the standalone sender from starting")
                ctl = control()
                if exec_ok(ctl, "SELECT 1") != [["1"]]:
                    raise RuntimeError("the server did not serve with an invalid ember.api_url")
                ctl.finish()
            finally:
                as_postgres("pg_ctl", "-D", PGDATA, "-m", "fast", "-t", "20", "stop")
            print("ok: an invalid ember.api_url keeps the sender from starting", flush=True)
            # Only ember.api_url reaches the receiver: the key now names a closed port.
            install(platform_url(key, "http://127.0.0.1:9"))
        start_server()
        try:
            ctl = control()
            if exec_ok(ctl, "SHOW ember.node") != [[node]]:
                raise RuntimeError("standalone sensor settings not applied")
            if exec_ok(ctl, f"SELECT '{MARKER}'") != [[MARKER]]:
                raise RuntimeError("standalone statement failed")
            exec_ok(ctl, "CREATE EXTENSION ember")
            if stats(ctl)[0] < 2:
                raise RuntimeError("standalone sender did not accept the submissions")
            ctl.finish()
        finally:
            as_postgres("pg_ctl", "-D", PGDATA, "-m", "fast", "-t", "20", "stop")


def main():
    initialize()
    if sys.argv[1] == "--smoke":
        return run_standalone(True)
    listen()
    start_server()
    try:
        run_vectors(sys.argv[1])
        run_portals()
        run_failures()
    finally:
        stop_listening()
        subprocess.run(["gosu", "postgres", "pg_ctl", "-D", PGDATA, "-m", "fast", "stop"], stdout=subprocess.DEVNULL)
    if failures:
        print(f"{failures} failed; server log:\n" + open(PGLOG).read()[-4000:])
        sys.exit(1)
    run_standalone(False)


main()
