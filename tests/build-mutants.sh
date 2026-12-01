#!/usr/bin/env bash

set -euo pipefail

suite=${1:?suite name required}
mutant_subdir=${2:-}
[[ -z $mutant_subdir || $mutant_subdir =~ ^[a-z0-9][a-z0-9-]*$ ]]
name=${PGCOPYDB_TEST_MUTANT:?mutant name required}
[[ $suite =~ ^cdc-[a-z0-9-]+$ ]]
[[ $name =~ ^[a-z0-9][a-z0-9-]*$ ]]

cd /usr/src/pgcopydb
patch -p1 --fuzz=0 < "tests/$suite/mutants${mutant_subdir:+/$mutant_subdir}/$name.patch"
make -s -C src/bin -j"$(nproc)"
install -D -m 755 src/bin/pgcopydb/pgcopydb "/mutants/$name/pgcopydb"
