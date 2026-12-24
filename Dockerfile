# Builds ember.so against the PostgreSQL of BUILD_IMAGE, an official postgres image on the oldest supported Debian: a
# library built on a newer glibc can need symbols an older one lacks, and then the server does not start. PG_IMAGE (an
# official Debian-based postgres image of the same major version, or one based on it) is the server it is tested in.
# `--target so --output DIR` writes the install directory (ember.so, the extension files, PG_MAJOR, install.sh); the
# `test` stage, which `make test` tests, is that PostgreSQL with the sensor installed by install.sh into the
# postgresql.conf.sample new clusters copy, and Python with psycopg and cryptography for tests/runner.py.
ARG PG_IMAGE=postgres:18
ARG BUILD_IMAGE=postgres:18-bookworm

FROM ${BUILD_IMAGE} AS build
RUN set -eux; \
    major="$(pg_config --version | sed -n 's/^PostgreSQL \([0-9]*\).*/\1/p')"; \
    apt-get update; apt-get install -y --no-install-recommends gcc make libc6-dev libkrb5-dev libssl-dev \
      "postgresql-server-dev-$major"; \
    rm -rf /var/lib/apt/lists/*
COPY ext/ /usr/src/ember/ext/
COPY --from=runtime include/ember_db.h /usr/src/ember/data/runtime/include/
ARG EXTRA_CFLAGS="-Wall -Wextra -Wno-unused-parameter"
# libpq-be.h (Port) includes the GSSAPI and OpenSSL headers. with_llvm=no: no JIT bitcode (it needs clang).
RUN set -eux; cd /usr/src/ember/ext; make with_llvm=no PG_CFLAGS="$EXTRA_CFLAGS"; mkdir /out; \
    cp ember.so ember.control ember--1.0.sql /out/; \
    pg_config --version | sed -n 's/^PostgreSQL \([0-9]*\).*/\1/p' > /out/PG_MAJOR
COPY install.sh /out/

FROM build AS bundle
COPY --from=runtime libember_native-linux-amd64.so /out/libember_native.so

FROM ${PG_IMAGE} AS test
RUN set -eux; apt-get update; apt-get install -y --no-install-recommends python3 python3-psycopg python3-cryptography; \
    rm -rf /var/lib/apt/lists/*
COPY --from=bundle /out/ /tmp/ember/
RUN /tmp/ember/install.sh --config "$(pg_config --sharedir)/postgresql.conf.sample" --socket /run/ember/ember.sock

FROM scratch AS so
COPY --from=bundle /out/ /
