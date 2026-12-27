# Each PostgreSQL major needs its own extension and install bundle.
.DEFAULT_GOAL := build
RUNTIME_ASSETS := ember-headers.tar.gz libember_native-linux-amd64.so ember-proto.tar.gz ember-conformance-linux-amd64.tar.gz
include runtime.mk

PG_IMAGE ?= postgres:18
PG_IMAGES ?= postgres:15 postgres:16 postgres:17 postgres:18
TEST_IMAGES ?= $(PG_IMAGES) $(PG_IMAGES:%=%-bookworm)
# Built on the oldest supported Debian, whatever PG_IMAGE runs on (Dockerfile).
BUILD_IMAGE ?= $(PG_IMAGE:%-bookworm=%)-bookworm
IMAGE_TAG := $(subst :,-,$(subst /,-,$(PG_IMAGE)))
OUT ?= $(CURDIR)/data/postgresql/$(IMAGE_TAG)
TEST_TAG := ember-postgresql-test:$(IMAGE_TAG)
DOCKER_BUILD := docker build --platform linux/amd64 --build-context runtime="$(RUNTIME_DIR)" -q \
	--build-arg PG_IMAGE="$(PG_IMAGE)" --build-arg BUILD_IMAGE="$(BUILD_IMAGE)" --build-arg EXTRA_CFLAGS="-Wall -Wextra -Wno-unused-parameter -Werror"
SENSOR_RUN := docker run --rm --platform linux/amd64 -v "$(CURDIR)/tests":/usr/src/ember/tests:ro \
	-v "$(RUNTIME_DIR)":/runtime:ro -e PYTHONPATH=/runtime/tests:/runtime/proto
SMOKE_NETWORK ?= host

.PHONY: build package package-all lint test-image test test-all smoke

build: runtime
	$(DOCKER_BUILD) --target so --output "type=local,dest=$(OUT)" .

package: build
	mkdir -p data/dist
	tar -czf data/dist/ember-$(IMAGE_TAG)-linux-amd64.tar.gz -C "$(OUT)" \
	  install.sh PG_MAJOR ember.so libember_native.so ember.control ember--1.0.sql

package-all:
	for image in $(PG_IMAGES); do $(MAKE) package PG_IMAGE="$$image" || exit 1; done

lint: runtime
	sh -n install.sh
	sh -n tests/run.sh
	$(DOCKER_BUILD) --target build . >/dev/null

test-image: runtime
	$(DOCKER_BUILD) --target test -t "$(TEST_TAG)" . >/dev/null

# The kernel's default queue of 10 datagrams drops submissions when a vector outruns `ember listen` on a busy machine.
test: test-image
	$(SENSOR_RUN) --sysctl net.unix.max_dgram_qlen=512 "$(TEST_TAG)" sh /usr/src/ember/tests/run.sh

test-all:
	for image in $(TEST_IMAGES); do $(MAKE) test PG_IMAGE="$$image" || exit 1; done

# Only the standalone sender contacts the platform; the transient server uses a Unix socket.
smoke: test-image
	test -f "$(EMBER_KEY_FILE)" && test -n "$(EMBER_NODE)" || { echo "set EMBER_KEY_FILE and EMBER_NODE"; exit 1; }
	$(SENSOR_RUN) --network "$(SMOKE_NETWORK)" -v "$(abspath $(EMBER_KEY_FILE))":/connection.key:ro \
	  -e EMBER_NODE -e EMBER_ADDRESSES -e EMBER_API_URL -e EMBER_ALLOW_INSECURE_HTTP "$(TEST_TAG)" \
	  python3 /usr/src/ember/tests/runner.py --smoke
