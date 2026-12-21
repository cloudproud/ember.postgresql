#!/bin/sh
# initdb copies the settings install.sh wrote to postgresql.conf.sample before the vector and failure-mode checks.
set -eu
export PATH="/runtime/bin:$PATH"
mkdir -p /run/ember
exec python3 "$(dirname "$0")/runner.py" /runtime/proto/vectors/db-postgresql.json
