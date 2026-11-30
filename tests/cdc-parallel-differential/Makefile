# Copyright (c) 2021 The PostgreSQL Global Development Group.
# Licensed under the PostgreSQL License.

PGVERSION ?= 16
export DIFF_ORIGIN_SETTING := $(if $(filter 18,$(PGVERSION)),-c max_active_replication_origins=40)

test:
	bash ../run-mutants.sh
	@if test "$${CDC_DIFFERENTIAL_FULL:-0}" = 1 && test -z "$${SOURCE_PGVERSION:-}"; then \
		SOURCE_PGVERSION=14 bash ../run-mutants.sh; \
	fi

.PHONY: test
