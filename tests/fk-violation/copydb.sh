#! /bin/bash

set -x
set -euo pipefail

# A foreign key that rows of the target violate no longer fails the clone: it
# is created NOT VALID and reported in schema/fkeys-violated.json. Where NOT
# VALID is refused, on a partitioned table before Postgres 18, the foreign key
# is reported and left out. PGCOPYDB_FAIL_ON_FK_VIOLATION=true keeps the old
# behaviour, where one violation fails the post-data restore.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }
fkey() {
    sql "${TGT}" -c "select coalesce((select convalidated::text from pg_constraint
                       where contype = 'f' and conname = '$1'
                         and conrelid = '$2'::regclass), 'missing')"
}

pgcopydb ping

sql "${SRC}" -1 -f /usr/src/pgcopydb/source.sql

dir=/tmp/fk-violation
pgcopydb clone --dir "${dir}" --drop-if-exists --no-owner

check 'violated foreign key' false "$(fkey child_parent_fk fkv.child)"
check 'valid foreign key' true "$(fkey ok_pid_fkey fkv.ok)"
check 'NOT VALID foreign key of the source' false "$(fkey nv_parent_fk fkv.nv)"
check 'comment on the violated foreign key' 'a child needs a parent' \
      "$(sql "${TGT}" -c "select obj_description(oid, 'pg_constraint') from pg_constraint where conname = 'child_parent_fk'")"
check 'orphan row on the target' 1 \
      "$(sql "${TGT}" -c 'select count(*) from fkv.child where pid = 999999')"

if [ "$(sql "${TGT}" -c 'show server_version_num')" -ge 180000 ]; then
    want_pt=false action_pt='not valid'
else
    want_pt=missing action_pt='not created'
fi
check 'violated foreign key on a partitioned table' "${want_pt}" "$(fkey pt_parent_fk fkv.pt)"

report="${dir}/schema/fkeys-violated.json"
check 'reported foreign keys' 2 "$(wc -l < "${report}")"
check 'action on fkv.child' 'not valid' \
      "$(grep child_parent_fk "${report}" | jq -r .action)"
check 'action on fkv.pt' "${action_pt}" \
      "$(grep pt_parent_fk "${report}" | jq -r .action)"
check 'reported key' 'Key (pid)=(999999) is not present in table "parent".' \
      "$(grep child_parent_fk "${report}" | jq -r .detail)"

# the old behaviour stays one variable away
rc=0
PGCOPYDB_FAIL_ON_FK_VIOLATION=true \
    pgcopydb clone --dir /tmp/fk-violation-fail --drop-if-exists --no-owner || rc=$?
if [ "${rc}" -eq 0 ]; then
    echo "FAIL: PGCOPYDB_FAIL_ON_FK_VIOLATION=true did not fail the clone" >&2
    exit 1
fi

echo "OK"
