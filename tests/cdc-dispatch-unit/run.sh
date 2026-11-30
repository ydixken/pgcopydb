#! /bin/bash

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
cd /usr/src/pgcopydb/src/bin/pgcopydb
pg_config --version

# shellcheck disable=SC2016
printf 'cflags:\n\t@echo $(CC) $(CFLAGS)\nlibs:\n\t@echo $(LDFLAGS) $(LIBS)\n' > /tmp/vars.mk
read -r -a cc <<< "$(make -s -f Makefile -f /tmp/vars.mk cflags)"
read -r -a libs <<< "$(make -s -f Makefile -f /tmp/vars.mk libs)"
objs=()
for obj in *.o; do
    test "${obj}" = main.o || objs+=("${obj}")
done

names=(dispatch facts keys map assign log worker worker-integration w terminal supervisor-integration topology)
if ! grep -Fq '"Follow mode is now done, %u WAL workers reached endpos ' follow.c; then
    echo 'FAIL: single-slot follow preserves the WAL worker done prefix'
    exit 1
fi
"${cc[@]}" -Dmain=pgcopydb_main -Wno-missing-prototypes -c main.c -o /tmp/main.o
for name in "${names[@]}"; do
    "${cc[@]}" -I. -c "${here}/${name}.c" -o "/tmp/${name}.o"
done

link_test() {
    for name in "${names[@]}"; do
        "${cc[@]}" "/tmp/${name}.o" /tmp/main.o "${objs[@]}" "${libs[@]}" -o "/tmp/${name}"
    done
}

run_tests() {
    for name in "${names[@]}"; do
        "/tmp/${name}" || return "$?"
    done
}

link_test
run_tests

for mutant in "${here}"/mutants/*.patch; do
    check=$(sed -n 's/^# check: //p' "${mutant}")
    test -n "${check}"
    patch -d ../../.. -p1 --fuzz=0 < "${mutant}"
    make -s -j"$(nproc)" pgcopydb
    link_test
    rc=0
    run_tests > /tmp/mutant.log 2>&1 || rc=$?
    cat /tmp/mutant.log
    test "${rc}" -eq 1
    grep -Fx "FAIL: ${check}" /tmp/mutant.log
    echo "caught: $(basename "${mutant}" .patch)"
    patch -R -d ../../.. -p1 --fuzz=0 < "${mutant}"
    make -s -j"$(nproc)" pgcopydb
done
