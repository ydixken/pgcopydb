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

"${cc[@]}" -Dmain=pgcopydb_main -Wno-missing-prototypes -c main.c -o /tmp/main.o
"${cc[@]}" -I. -c "${here}/dispatch.c" -o /tmp/dispatch.o

link_test() {
    "${cc[@]}" /tmp/dispatch.o /tmp/main.o "${objs[@]}" "${libs[@]}" -o /tmp/dispatch
}

link_test
/tmp/dispatch

for mutant in "${here}"/mutants/*.patch; do
    check=$(sed -n 's/^# check: //p' "${mutant}")
    test -n "${check}"
    patch -d ../../.. -p1 --fuzz=0 < "${mutant}"
    make -s -j"$(nproc)" pgcopydb
    link_test
    rc=0
    /tmp/dispatch > /tmp/mutant.log 2>&1 || rc=$?
    cat /tmp/mutant.log
    test "${rc}" -eq 1
    grep -Fx "FAIL: ${check}" /tmp/mutant.log
    echo "caught: $(basename "${mutant}" .patch)"
    patch -R -d ../../.. -p1 --fuzz=0 < "${mutant}"
    make -s -j"$(nproc)" pgcopydb
done
