# Copyright (c) 2021 The PostgreSQL Global Development Group.
# Licensed under the PostgreSQL License.

test:
	PGCOPYDB_TEST_MUTANT_SUBDIR=phase2 bash ../run-mutants.sh

down:
	docker compose down -v --remove-orphans

build:
	docker compose build --quiet

.PHONY: test down build
