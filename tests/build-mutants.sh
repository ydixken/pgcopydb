#!/usr/bin/env bash

set -euo pipefail

suite=${1:?suite name required}
[[ $suite =~ ^cdc-[a-z0-9-]+$ ]]
cd /usr/src/pgcopydb

selected=${PGCOPYDB_TEST_MUTANT:-}
shopt -s nullglob
patches=("tests/$suite/mutants/"*.patch)
[[ -f ${patches[0]:-} ]]

built=0
for mutant in "${patches[@]}"; do
    name=${mutant##*/}
    name=${name%.patch}
    [[ $name =~ ^[a-z0-9][a-z0-9-]*$ ]]
    [[ -z $selected || $selected == "$name" ]] || continue

    patch -p1 --fuzz=0 < "$mutant"
    make -s -C src/bin -j"$(nproc)"
    install -D -m 755 src/bin/pgcopydb/pgcopydb "/mutants/$name/pgcopydb"
    patch -R -p1 --fuzz=0 < "$mutant"
    built=$((built + 1))
done

test "$built" -gt 0
