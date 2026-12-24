# PostgreSQL sensor

Captures what a PostgreSQL server does as the database cluster's sensor. It can send standalone or through the
optional host agent:

- **`db`**: every statement a client runs, as it completes: its text (up to 64 KiB, the placeholders of prepared
  statements but never their parameter values), the database, the session role, the client's address and program
  (`application_name`), the backend pid, and the result: SQLSTATE (`0` on success) and the rows returned or changed.
  Statements that fail are reported too, syntax errors included: an injected statement fails or does something the
  profile has never seen. The SQL that functions, procedures and `DO` blocks run is part of the statement that
  called them, not reported separately.
- **`db_session`**: every connection attempt, successful or failed: the user and database the client asked for, its
  program, the `pg_hba.conf` method and the SQLSTATE of a failure (a wrong password, a `reject` rule, any other
  refusal while it connects).

Secret values are replaced with `[redacted]` before a statement is sealed; you choose what else is
("[Redaction](#redaction)").

The platform joins a statement to the service request that ran it through the backend pid, which the service's
sensor reports when it connects (`pg_connect`), and keeps it in the stream of that service against this database.

A backend never waits on the sender or writes to clients. A full or unavailable local queue drops and counts
submissions. The sender extracts observations and seals raw events before signing and uploading them.

## Get the installer

Supported: PostgreSQL 15, 16, 17 and 18 on Linux amd64 with glibc 2.34 or later (the official Debian-based `postgres`
images, PGDG and distribution packages). Alpine images (musl) are not supported.

Download the archive for your server's **major version** and `SHA256SUMS` from the same
[release](https://github.com/cloudproud/ember.postgresql/releases). For example, for PostgreSQL 17, in an empty
directory:

```shell
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf ember-postgres-17-linux-amd64.tar.gz
```

The bundle contains `install.sh`, `PG_MAJOR`, `ember.so`, `libember_native.so`, `ember.control` and
`ember--1.0.sql`. No runtime download is needed on the database host.

## Build and test from source

Use GNU Make, curl, sha256sum, tar and Docker with BuildKit and Linux amd64 support. Run from this repository:

```shell
make build PG_IMAGE=postgres:17    # installer in data/postgresql/postgres-17/
make package PG_IMAGE=postgres:17  # archive in data/dist/
make package-all                   # one archive per supported major
make lint test                     # default: postgres:18
make test PG_IMAGE=postgres:15
make test-all                      # PostgreSQL 15 through 18, on Debian 12 and 13
```

The extension is compiled in `BUILD_IMAGE`, by default PG_IMAGE's Debian 12 (bookworm) variant, so it also loads on
systems older than the server image. Set it when `PG_IMAGE` is not an official tag.

`make runtime` runs automatically. It verifies the [Ember runtime](https://github.com/cloudproud/ember.runtime/releases)
assets pinned by `runtime.version` and `runtime.sha256` and installs them in `data/runtime/`. Use
`make runtime-update VERSION=vX.Y.Z` to update the pin and commit both lock files. Set `RUNTIME_SOURCE` to the
absolute path of a local release directory to use its files instead of downloading them.

Without Docker, on a Linux amd64 machine with the server development files (`postgresql-server-dev-17` or
`postgresql17-devel`), install the files directly and configure `shared_preload_libraries` and sender settings
manually:

```shell
make runtime
make -C ext with_llvm=no && sudo make -C ext with_llvm=no install
sudo install -m 0755 data/runtime/libember_native-linux-amd64.so "$(pg_config --pkglibdir)/libember_native.so"
```

`make test` installs the extension in a fresh cluster, checks the runtime's `db-postgresql.json` vectors with
`ember listen`, exercises configuration restrictions and unavailable or full sockets, then checks signed standalone
enrollment and sealed captures against a local receiver, and opens sealed statements to check their redaction. Pull
requests test the default server. Pushes to `main` and adapter tags (`v*`, independent of the runtime version) test
every server before a tagged release can publish.

For a live smoke test, use a dedicated test cluster key and check the cluster's activity on the test platform:

```shell
make smoke EMBER_KEY_FILE=/etc/ember/test.key EMBER_NODE=pg-main
```

The key is mounted read-only. `SMOKE_NETWORK` defaults to `host`; `EMBER_ADDRESSES` overrides `127.0.0.1:5432`;
`EMBER_API_URL` sets `ember.api_url`.

## Install

### Standalone

Allow outbound HTTPS to the edge API in the connection key (or `--api-url`). New keys default to
`https://edge.lab.ember.cloudproud.io`.

Store the connection key for the `database_cluster` node in a file readable only by `postgres` (mode `0600`).
Copy the build directory to the host and run as root:

```shell
./install.sh --config /etc/postgresql/17/main/conf.d/ember.conf \
  --key-file /etc/ember/cluster.key --node pg-main \
  --addresses 10.0.0.5:5432,unix:/var/run/postgresql/.s.PGSQL.5432
```

List the normalized addresses services use so their requests can be joined to statements. To reach another edge
API than the key names, add `--api-url https://edge.example.com`: it becomes `ember.api_url`. The installer places
`libember_native.so` beside `ember.so`. Restart PostgreSQL. Reserve one `max_worker_processes` slot for the Ember
background worker. Only that worker loads the sender, reads the key and connects to the edge API over HTTPS; the
postmaster and client backends never run sender threads. An unavailable sender never switches to the agent.
Restart after changing the key file. In containers, configure the path at build time and mount the key read-only
at runtime; never copy it into the image.

To remove more than secret values, add `--redact 'query.email, query.$*'` and
`--identity-key-file /etc/ember/identity.key` ("[Redaction](#redaction)").

### With a host agent

Update the agent first: this version needs an agent built with Ember runtime 0.7.0 or later. An older one drops the
sensor's session events.

1. Configure the cluster in the agent (`[[cluster]]` with its own `socket_dir`, for example `/run/ember/pg-main`,
   `uids` the server's user and `addresses` every address services connect to).
2. Copy the build directory to the database host and run its installer as the user that owns PostgreSQL's
   directories (root for packages):

   ```shell
   ./install.sh --config /etc/postgresql/17/main/conf.d/ember.conf --socket /run/ember/pg-main/ember.sock
   ```

   It checks that `pg_config --version` is the major version the sensor was built for, copies `ember.so` into
   `pg_config --pkglibdir` (and the optional extension files into its `extension/` directory), and adds to the
   `--config` file:

   ```ini
   shared_preload_libraries = 'ember'        # plus the libraries the file already listed
   ember.socket = '/run/ember/pg-main/ember.sock'
   ```

   `--config` may be `postgresql.conf` itself, a file in Debian's `conf.d/`, or the `postgresql.conf.sample` that
   new clusters copy. A rerun replaces what it added. Without `--config` it prints the settings to add. If
   `ALTER SYSTEM` set `shared_preload_libraries` (`postgresql.auto.conf`), that value wins: add `ember` there.
   `--pg-config PATH` picks one installation among several.
3. Restart PostgreSQL: `shared_preload_libraries` is read at server start.

### Docker

Build the sensor for the image, then extend it; the installer configures the sample `initdb` copies, so a new data
directory starts with the sensor (an existing one needs the two settings in its `postgresql.conf`, or `-c` options):

```dockerfile
FROM postgres:17
COPY data/postgresql/postgres-17/ /tmp/ember/
RUN /tmp/ember/install.sh --config "$(pg_config --sharedir)/postgresql.conf.sample" && rm -rf /tmp/ember
```

Mount the cluster's socket directory at `/run/ember` (the default `ember.socket` is `/run/ember/ember.sock`):

```shell
docker run … -v /run/ember/pg-main:/run/ember -v pgdata:/var/lib/postgresql shop-postgres
# an existing data directory without the settings:
docker run … shop-postgres postgres -c shared_preload_libraries=ember -c ember.socket=/run/ember/ember.sock
```

The image's `postgres` user is uid 999: the agent's `uids = [999]`.

### Settings are system settings

| setting | default | |
|---|---|---|
| `shared_preload_libraries = 'ember'` | | loads the sensor (loading it any other way does nothing) |
| `ember.key_file` | empty | standalone: absolute path of the connection key; read at server start |
| `ember.node` | empty | standalone: database cluster name; read at server start |
| `ember.addresses` | empty | standalone: comma-separated normalized server addresses; read at server start |
| `ember.api_url` | empty | standalone: edge API URL replacing the key's (empty: the key's); read at server start |
| `ember.redact` | empty | standalone: redaction rules ("[Redaction](#redaction)"); read at server start |
| `ember.identity_key_file` | empty | standalone: absolute path of the identity key; read at server start |
| `ember.socket` | `/run/ember/ember.sock` | agent socket; used only when all standalone settings are empty |
| `ember.capture_limit` | `64kB` | statement bytes captured (0 to `128kB`); reloadable |
| `ember.enabled` | `on` | reloadable |

They come from the server's configuration (`postgresql.conf`, `ALTER SYSTEM` by a superuser); sessions cannot `SET`
them, so a client cannot switch the sensor off or shrink what it captures.

## Redaction

Redaction runs on the database host, before anything is hashed, sealed or sent. A redacted value is the string
`[redacted]`; the statement around it, its result and its row count stay.

Without any setting, secrets that a name points to go: literals of columns and settings whose name says so (`password`,
`token`, `api_key`, `private_key`, `session` and the like), passwords a statement sets, and `name=value` pairs, JSON
fields and URL passwords inside other literals and comments. Everything else stays in the sealed evidence, also under a
generic name such as `value`.

| statement | sealed |
|---|---|
| `INSERT INTO users (name, user_pass) VALUES ('ann', 'x')` | `INSERT INTO users (name, user_pass) VALUES ('ann', '[redacted]')` |
| `ALTER ROLE app PASSWORD 'x'` | `ALTER ROLE app PASSWORD '[redacted]'` |
| `UPDATE users SET password = crypt('x', gen_salt('bf'))` | `UPDATE users SET password = crypt('[redacted]', gen_salt('[redacted]'))` |
| `… CONNECTION 'host=db user=app password=x'` | `… CONNECTION 'host=db user=app password=[redacted]'` |
| `… VALUES ('{"password":"x","color":"blue"}')` | `… VALUES ('{"password":"[redacted]","color":"blue"}')` |
| `SELECT * FROM settings WHERE value = 'blue'` | unchanged |
| `SELECT * FROM users WHERE token = $1` | unchanged: parameter values are never captured |

`ember.redact` holds rules for everything else, separated by commas or whitespace:

```ini
ember.redact = 'query.email, query.value, query.$*'
ember.identity_key_file = '/etc/ember/identity.key'
```

- `query.COLUMN` names the literals compared with, assigned to or inserted into a column. A literal without a column is
  `query.$1`, `query.$2`, … in the order of the statement: function arguments, and `INSERT` without a column list.
  `query.$*` is all of those.
- `session.program` is the client's `application_name`; `session.user` and `session.database` are what a login asked for.
- `*` matches any characters, and `!` keeps what it matches. The last matching rule wins: `query.*, !query.color, !query.id`
  removes every literal except those of two columns.
- A value a rule removes is also gone from the learned profile, so detection no longer sees changes in it. Name the
  columns that need it rather than `query.*`.
- `ember.identity_key_file` names a file with 32 to 1024 bytes, readable only by `postgres`. The session role and the
  client address become keyed hashes; Ember never receives the key.
- With an invalid rule or an unreadable key the sender does not start: the server log says so, PostgreSQL serves as
  before, and nothing is reported.

These settings belong to the standalone sender. With a host agent the statement crosses the host's Unix socket as it
is, and the agent redacts it before sealing: set `redact` and `identity_key_file` in the agent's configuration.
`ember.redact` without a connection key sends nothing, rather than sending to an agent that does not know the rules.

Names of tables, columns and databases are never redacted. Some secrets need a rule:

- `query.$*` for literals the sender cannot tie to a column: positional values (`INSERT INTO users VALUES ('ann', 'x')`),
  function arguments, also named ones (`pgp_sym_encrypt(card, 'x')`, `login(password => 'x')`), `INSERT … SELECT`,
  `MERGE`, `SET (name, password) = (…)`, `password = ANY(ARRAY['x'])`, `'x'::text = password`, a column's `DEFAULT` and
  `SELECT 'x' AS password`.
- The rule of its column for a secret in free text (`Bearer x`).
- `query` to remove every literal and comment.

## Check that it works

- `SHOW shared_preload_libraries;` lists `ember`; `SHOW ember.node;` names the cluster in standalone mode.
- Check the cluster instance and activity in Ember to confirm delivery. Local counters are not acknowledgments.
- `CREATE EXTENSION ember;` (optional, in any database) adds `ember_stats()`: `SELECT * FROM ember_stats();` returns
  the submissions the server sent and dropped since it started.
- With a host agent, `SHOW ember.socket;` names the socket. The agent's `/metrics` counts the cluster's submissions:
  `ember_agent_submissions_total{socket="cluster:pg-main",result="accepted"}`.
- To see the events themselves, stop the agent and run `ember listen /run/ember/pg-main/ember.sock`.
- Drops are logged to the server log at most once a minute: `ember: dropped N submissions …`. A missing socket
  means the agent is not running or the directory is not mounted.

## Notes

- A statement's text is the part of the query string that is that statement, without surrounding whitespace and
  the `;` separating it from the next; a query that does not parse (a syntax error, or an analysis error in a
  query of several statements) is reported whole. The text is in the database's encoding; names (role, database,
  `application_name`) are sent as UTF-8, other bytes replaced.
- A statement completes when its portal closes: with the extended protocol, at the next statement or the end of
  the transaction or savepoint, rolled back or not; its time is when it started (`Bind` for the extended protocol)
  and its rows are those of all its fetches.
- The principal is `session_user` as the statement started: a superuser's `SET SESSION AUTHORIZATION` changes it,
  `SET ROLE` does not.
- An error at commit (a deferred constraint, a serialization failure) is reported as a further, failed event of the
  statement that committed (`COMMIT`, or the last statement of an implicit transaction).
- Failed statements are seen when their error reaches the server log: with `log_min_messages` set above `error`
  they are not reported.
- A login that authenticates and then fails (an unknown database, or an unknown role with `trust`) is reported as a
  successful `db_session`; a client that disconnects while asked for a password (as `psql` does before prompting)
  made no attempt and is not reported.
- Parallel workers, autovacuum, replication connections' commands and background workers report nothing. Statements
  that run at commit outside the client's query (deferred triggers' SQL) are not reported separately.
- More than 16 open portals at once (cursors of the extended protocol) are not tracked: the further ones are counted
  as dropped.
