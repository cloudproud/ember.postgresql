#!/bin/sh
# Installs the Ember PostgreSQL sensor from this directory (`make build` or an unpacked release) into the
# PostgreSQL that `pg_config` names, and optionally configures it (README.md, "Install").
#
#   install.sh [--config FILE] [--socket PATH | --key-file PATH --node NAME --addresses LIST [--api-url URL]
#              [--redact RULES] [--identity-key-file PATH]] [--pg-config PATH]
#
# --config FILE   adds `shared_preload_libraries` (its existing list plus ember) and sender settings to FILE
#                 (postgresql.conf, a file in Debian's conf.d/, or the postgresql.conf.sample new clusters copy),
#                 replacing what an earlier run added. Without it, the settings to add are printed.
# --socket PATH   ember.socket: the agent's cluster socket (default /run/ember/ember.sock).
# --key-file PATH standalone: absolute path to the connection key on the server.
# --node NAME     standalone: name of the database cluster.
# --addresses LIST standalone: comma-separated normalized addresses clients use.
# --api-url URL   standalone: the edge API URL, replacing the connection key's (default: the key's).
# --redact RULES  standalone: redaction rules, separated by commas or spaces (README.md, "Redaction").
# --identity-key-file PATH standalone: absolute path to the key that pseudonymizes users and addresses.
# --pg-config     the pg_config of the PostgreSQL to install into (default: pg_config on PATH).
set -eu

dir=$(cd "$(dirname "$0")" && pwd)
config=
socket=
key_file=
node=
addresses=
api_url=
redact=
identity_key_file=
pg_config=pg_config

while [ $# -gt 0 ]; do
	case $1 in
	--config) config=$2; shift 2 ;;
	--socket) socket=$2; shift 2 ;;
	--key-file) key_file=$2; shift 2 ;;
	--node) node=$2; shift 2 ;;
	--addresses) addresses=$2; shift 2 ;;
	--api-url) api_url=$2; shift 2 ;;
	--redact) redact=$2; shift 2 ;;
	--identity-key-file) identity_key_file=$2; shift 2 ;;
	--pg-config) pg_config=$2; shift 2 ;;
	-h | --help) sed -n '2,/^set -eu/{ /^#/s/^# \{0,1\}//p; }' "$0"; exit 0 ;;
	*) echo "install.sh: unknown argument $1 (see --help)" >&2; exit 2 ;;
	esac
done

die() {
	echo "install.sh: $*" >&2
	exit 1
}

command -v "$pg_config" >/dev/null 2>&1 || die "$pg_config not found: pass --pg-config PATH"
version=$("$pg_config" --version)
major=$(echo "$version" | sed -n 's/^PostgreSQL \([0-9][0-9]*\).*/\1/p')
built=$(cat "$dir/PG_MAJOR")
[ -n "$major" ] || die "cannot read the major version of: $version"
[ "$major" = "$built" ] || die "this ember.so is for PostgreSQL $built, $pg_config is $version: build it for $major"
case "$key_file$node$addresses$api_url$redact$identity_key_file$socket" in
*\"* | *\'* | *\\* | *[[:cntrl:]]*) die "settings must not contain quotes, backslashes or control characters" ;;
esac
if [ -n "$key_file$node$addresses$api_url$redact$identity_key_file" ]; then
	[ -z "$socket" ] || die "use either standalone settings or --socket (the agent's configuration has its own redact)"
	case $key_file in
	/*) ;;
	*) die "standalone requires an absolute --key-file" ;;
	esac
	case $node in
	'' | *[!A-Za-z0-9_.-]*) die "standalone requires --node (letters, digits, dot, underscore or dash)" ;;
	esac
	[ "${#node}" -le 64 ] || die "--node too long"
	[ -n "$addresses" ] || die "standalone requires --addresses"
	case $identity_key_file in
	'' | /*) ;;
	*) die "--identity-key-file must be an absolute path" ;;
	esac
	settings="ember.key_file = '$key_file'
ember.node = '$node'
ember.addresses = '$addresses'"
	[ -z "$api_url" ] || settings="$settings
ember.api_url = '$api_url'"
	[ -z "$redact" ] || settings="$settings
ember.redact = '$redact'"
	[ -z "$identity_key_file" ] || settings="$settings
ember.identity_key_file = '$identity_key_file'"
else
	socket=${socket:-/run/ember/ember.sock}
	case $socket in
	/*) ;;
	*) die "--socket must be an absolute path" ;;
	esac
	settings="ember.socket = '$socket'"
fi

libdir=$("$pg_config" --pkglibdir)
extdir="$("$pg_config" --sharedir)/extension"
install -m 0755 "$dir/libember_native.so" "$dir/ember.so" "$libdir/"
install -d "$extdir"
install -m 0644 "$dir/ember.control" "$dir/ember--1.0.sql" "$extdir/"
echo "installed $libdir/ember.so ($version)"

if [ -z "$config" ]; then
	cat <<EOF

Add to postgresql.conf (keep the libraries shared_preload_libraries already lists):

    shared_preload_libraries = 'ember'
$settings

or rerun with --config FILE. Then restart PostgreSQL (shared_preload_libraries is read at server start), for
example: systemctl restart postgresql, pg_ctl restart -D "\$PGDATA", or restart the container.
EOF
	exit 0
fi

begin='# ember: added by install.sh'
end='# ember: end'
[ -e "$config" ] || : >"$config"
# FILE without an earlier run's block, and the libraries its last active shared_preload_libraries lists.
rest=$(awk -v b="$begin" -v e="$end" '$0 == b { skip = 1; next } $0 == e { skip = 0; next } !skip' "$config")
key='^[[:space:]]*shared_preload_libraries[[:space:]]*=\{0,1\}[[:space:]]*'
libs=$(printf '%s\n' "$rest" | sed -n -e "s/$key'\([^']*\)'.*/\1/p" -e t -e "s/$key\([A-Za-z0-9_\$.,-]\{1,\}\).*/\1/p" |
	tail -n 1)
libs=$(printf '%s' "$libs" | tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v -x -e '' -e ember |
	paste -s -d, - || true)
libs=${libs:+$libs,}ember
# Written through the existing file, so a symlink (the official images' postgresql.conf.sample) stays one.
{
	[ -z "$rest" ] || printf '%s\n' "$rest"
	printf '%s\n' "$begin" "shared_preload_libraries = '$libs'" "$settings" "$end"
} >"$config.ember.tmp"
cat "$config.ember.tmp" >"$config"
rm -f "$config.ember.tmp"
echo "configured $config: shared_preload_libraries = '$libs' and Ember sender settings"

auto="$(dirname "$config")/postgresql.auto.conf"
if [ -f "$auto" ] && grep -q '^[[:space:]]*shared_preload_libraries' "$auto"; then
	echo "warning: $auto (ALTER SYSTEM) sets shared_preload_libraries and wins: add ember there" >&2
fi
cat <<EOF

Restart PostgreSQL to load the sensor (shared_preload_libraries is read at server start), for example:
systemctl restart postgresql, pg_ctl restart -D "\$PGDATA", or restart the container.
EOF
