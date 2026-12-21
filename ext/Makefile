# PGXS build of ember.so and its optional SQL extension (ember_stats()): make [PG_CONFIG=...] [PG_CFLAGS=...] install
MODULES = ember
PG_CPPFLAGS = -I$(abspath ../data/runtime/include)
EXTENSION = ember
DATA = ember--1.0.sql
PGFILEDESC = "ember - the Ember PostgreSQL sensor"

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
