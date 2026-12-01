# Copyright (c) 2021 The PostgreSQL Global Development Group.
# Licensed under the PostgreSQL License.

ifeq ($(filter-out all acquire-bound,$(CASE)),)
export PGCOPYDB_TEST_LOG_COLLECTOR = on
export PGCOPYDB_TEST_LOG_DESTINATION = jsonlog
endif

test:
ifneq ($(filter between-origins before-marker,$(CASE)),)
	$(MAKE) -C ../cdc-parallel-endpos CASE="$(CASE)"
else
	PGCOPYDB_TEST_MUTANT_SUBDIR=phase2 bash ../run-mutants.sh
ifeq ($(filter-out all,$(CASE)),)
	$(MAKE) -C ../cdc-parallel-endpos CASE=between-origins
	$(MAKE) -C ../cdc-parallel-endpos CASE=before-marker
endif
endif

down:
	docker compose down -v --remove-orphans

build:
	docker compose build --quiet

.PHONY: test down build
