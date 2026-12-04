#! /bin/bash

set -x
set -euo pipefail

# A foreign key that rows of the target violate no longer fails the clone: it
# is created NOT VALID and reported in schema/fkeys-violated.json. Where NOT
# VALID is refused, on a partitioned table before Postgres 18, the foreign key
# is reported, left out, and the run exits 122 once its other steps are done.
# A resume reports it again from the report file, including one that skips
# post-data. PGCOPYDB_FAIL_ON_FK_VIOLATION=true keeps the old behaviour, where
# one violation fails the post-data restore.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }
fkey() {
    sql "${TGT}" -c "select coalesce((select convalidated::text from pg_constraint
                       where contype = 'f' and conname = '$1'
                         and conrelid = '$2'::regclass), 'missing')"
}

# logged pattern file: yes when the log matches pattern
logged() { grep -qE "$1" "$2" && echo yes || echo no; }

pgcopydb ping

sql "${SRC}" -1 -f /usr/src/pgcopydb/source.sql

# Postgres 18 creates a NOT VALID foreign key on a partitioned table, 13 to 17
# refuse it with 42809, which leaves the foreign key out and exits 122
if [ "$(sql "${TGT}" -c 'show server_version_num')" -ge 180000 ]; then
    want_pt=false action_pt='not valid' want_rc=0
else
    want_pt=missing action_pt='not created' want_rc=122
fi

dir=/tmp/fk-violation
log=/tmp/fk-violation.log
rc=0
pgcopydb clone --dir "${dir}" --drop-if-exists --no-owner > "${log}" 2>&1 || rc=$?
cat "${log}"
check 'clone exit code' "${want_rc}" "${rc}"

check 'violated foreign key' false "$(fkey child_parent_fk fkv.child)"
check 'valid foreign key' true "$(fkey ok_pid_fkey fkv.ok)"
check 'NOT VALID foreign key of the source' false "$(fkey nv_parent_fk fkv.nv)"
check 'comment on the violated foreign key' 'a child needs a parent' \
      "$(sql "${TGT}" -c "select obj_description(oid, 'pg_constraint') from pg_constraint where conname = 'child_parent_fk'")"
check 'orphan row on the target' 1 \
      "$(sql "${TGT}" -c 'select count(*) from fkv.child where pid = 999999')"
check 'violated foreign key on a partitioned table' "${want_pt}" "$(fkey pt_parent_fk fkv.pt)"

# the lookup matches the pg_restore list name against "schema table constraint
# ", so the row of "sp fk" answers for "sp fk one" unless what follows the
# prefix is the owner alone
check 'satisfied foreign key whose name is a prefix' true "$(fkey 'sp fk' fkv.sp)"
check 'violated foreign key that holds that prefix' false \
      "$(fkey 'sp fk one' fkv.sp)"

report="${dir}/schema/fkeys-violated.json"
check 'reported foreign keys' 3 "$(wc -l < "${report}")"
check 'action on fkv.child' 'not valid' \
      "$(grep child_parent_fk "${report}" | jq -r .action)"
check 'action on fkv.sp' 'not valid' \
      "$(grep 'sp fk one' "${report}" | jq -r .action)"
check 'action on fkv.pt' "${action_pt}" \
      "$(grep pt_parent_fk "${report}" | jq -r .action)"
check 'reported key' 'Key (pid)=(999999) is not present in table "parent".' \
      "$(grep child_parent_fk "${report}" | jq -r .detail)"

# the consuming operator classifies log lines, so the prefix is a contract.
# One line per foreign key, not one per pass that looked at it.
if [ "${want_rc}" -ne 0 ]; then
    check 'the error line names the foreign key left out' yes \
          "$(logged 'Foreign key not created: .*pt_parent_fk' "${log}")"
    check 'the error line appears once' 1 \
          "$(grep -c 'Foreign key not created: ' "${log}" || true)"
else
    check 'no foreign key was left out' 0 \
          "$(grep -c 'Foreign key not created: ' "${log}" || true)"
fi

#
# a second attempt, as after an attempt that died before post-data finished:
# the pass runs again over a target that already holds foreign keys NOT VALID.
# Creating one of those returns 42710 and reads as "already existed", so the
# lookup is the only place that can report it.
#
sqlite3 -init /dev/null -batch "${dir}/schema/source.db" \
        "update timings set done_time_epoch = null where label = 'Finalize Schema'"

log2=/tmp/fk-violation-again.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
         > "${log2}" 2>&1 || rc=$?
cat "${log2}"
check 'second attempt exit code' "${want_rc}" "${rc}"
check 'the foreign key left NOT VALID is reported again' 2 \
      "$(grep -c child_parent_fk "${report}" || true)"
check 'the report says where it came from' \
      'a previous attempt created it NOT VALID' \
      "$(grep child_parent_fk "${report}" | tail -1 | jq -r .message)"
check 'it is still NOT VALID' false "$(fkey child_parent_fk fkv.child)"
check 'the NOT VALID foreign key of the source is not reported' 0 \
      "$(grep -c nv_parent_fk "${report}" || true)"

#
# a resume that skips post-data reports what the report file holds: the pass
# that found those foreign keys never runs again, so nothing else can
#
log3=/tmp/fk-violation-skip.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
         > "${log3}" 2>&1 || rc=$?
cat "${log3}"
check 'post-data was skipped' yes \
      "$(logged 'Skipping pg_restore for --section=post-data' "${log3}")"
check 'resume exit code' "${want_rc}" "${rc}"
if [ "${want_rc}" -ne 0 ]; then
    check 'the resume names the foreign key left out' yes \
          "$(logged 'Foreign key not created: .*pt_parent_fk' "${log3}")"
fi

#
# the exit code must not depend on which command ran the pass: restore
# post-data reads the report of the work directory it is given, and copy db
# creates the foreign keys itself
#
log4=/tmp/fk-violation-restore.log
rc=0
pgcopydb restore post-data --dir "${dir}" --resume --not-consistent --no-owner \
         > "${log4}" 2>&1 || rc=$?
cat "${log4}"
check 'restore post-data exit code' "${want_rc}" "${rc}"

log5=/tmp/fk-violation-restore-schema.log
rc=0
pgcopydb restore schema --dir "${dir}" --resume --not-consistent --no-owner \
         > "${log5}" 2>&1 || rc=$?
cat "${log5}"
check 'restore schema exit code' "${want_rc}" "${rc}"

# copy db is cli_clone under another name, so this one guards against a
# regression rather than covering a path of its own
log6=/tmp/fk-violation-copy.log
rc=0
pgcopydb copy db --dir /tmp/fk-violation-copy --drop-if-exists --no-owner \
         > "${log6}" 2>&1 || rc=$?
cat "${log6}"
check 'copy db exit code' "${want_rc}" "${rc}"
if [ "${want_rc}" -ne 0 ]; then
    check 'copy db names the foreign key left out' yes \
          "$(logged 'Foreign key not created: .*pt_parent_fk' "${log6}")"
fi

#
# a foreign key created by hand clears itself. The verdict comes from the
# target and not from the report, or the work directory would stay terminal
# and the only way out would be to copy everything again.
#
if [ "${want_rc}" -ne 0 ]; then
    sql "${TGT}" -c 'delete from fkv.pt where pid not in (select id from fkv.parent)' \
                 -c 'alter table fkv.pt add constraint pt_parent_fk
                     foreign key (pid) references fkv.parent (id)'
    log9=/tmp/fk-violation-repaired.log
    rc=0
    pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
             > "${log9}" 2>&1 || rc=$?
    cat "${log9}"
    check 'a repaired foreign key exits 0' 0 "${rc}"
    check 'a repaired foreign key is not reported' 0 \
          "$(grep -c 'Foreign key not created: ' "${log9}" || true)"
    check 'the stale report line is called out' yes \
          "$(logged 'the report line is stale' "${log9}")"
fi

# the old behaviour stays one variable away
rc=0
PGCOPYDB_FAIL_ON_FK_VIOLATION=true \
    pgcopydb clone --dir /tmp/fk-violation-fail --drop-if-exists --no-owner || rc=$?
if [ "${rc}" -eq 0 ]; then
    echo "FAIL: PGCOPYDB_FAIL_ON_FK_VIOLATION=true did not fail the clone" >&2
    exit 1
fi

#
# --all-databases keeps one report per database, under <topdir>/db/<datname>,
# so a check on the top-level work directory sees none of them. fkv2 keeps its
# orphan rows and postgres does not, so the run has to finish both databases
# and only then report the one that left a foreign key out.
#
createdb -h source -U postgres fkv2
sql "${SRC%/*}/fkv2" -1 -f /usr/src/pgcopydb/source.sql > /dev/null

# drop_orphans uri: the rows that violate a foreign key marked valid
drop_orphans() {
    sql "$1" -c 'delete from fkv.child where pid not in (select id from fkv.parent)' \
             -c 'delete from fkv.pt where pid not in (select id from fkv.parent)' \
             -c 'delete from fkv.sp where qid not in (select id from fkv.parent)' > /dev/null
}

# counts uri: one row per table of the fkv schema, to compare source to target
counts() {
    sql "$1" -c "select string_agg(t || '=' || n, ' ' order by t) from (
                   select 'parent' t, count(*) n from fkv.parent
                   union all select 'child', count(*) from fkv.child
                   union all select 'ok', count(*) from fkv.ok
                   union all select 'pt', count(*) from fkv.pt
                   union all select 'sp', count(*) from fkv.sp
                   union all select 'nv', count(*) from fkv.nv) x"
}

# --all-databases creates the target databases itself and cannot drop the one
# it is connected to, so the target starts from nothing instead of
# --drop-if-exists. alldb <dir> <log> leaves the exit status in rc.
alldb() {
    sql "${TGT}" -c 'drop schema if exists fkv cascade' > /dev/null
    dropdb -h target -U postgres --if-exists fkv2
    rc=0
    pgcopydb clone --all-databases --dir "$1" --no-owner --skip-collations \
             > "$2" 2>&1 || rc=$?
    cat "$2"
}

drop_orphans "${SRC}"

log7=/tmp/fk-violation-alldb.log
alldb /tmp/fk-violation-alldb "${log7}"
check 'all-databases exit code' "${want_rc}" "${rc}"
if [ "${want_rc}" -ne 0 ]; then
    check 'all-databases names the report of the database that holds it' yes \
          "$(logged 'Foreign key not created: .*db/fkv2/schema/fkeys-violated.json' "${log7}")"
    check 'the database without the violation is not reported' no \
          "$(logged 'Foreign key not created: .*db/postgres/schema' "${log7}")"
fi

# the run finishes the copy and reports afterwards, so both databases are whole
check 'the database without the violation arrived whole' "$(counts "${SRC}")" \
      "$(counts "${TGT}")"
check 'the database with the violation arrived whole' "$(counts "${SRC%/*}/fkv2")" \
      "$(counts "${TGT%/*}/fkv2")"

# with no violation left anywhere, the same two databases must exit 0
drop_orphans "${SRC%/*}/fkv2"

log8=/tmp/fk-violation-alldb-clean.log
alldb /tmp/fk-violation-alldb-clean "${log8}"
check 'all-databases with no violation exits 0' 0 "${rc}"
check 'all-databases with no violation reports nothing' 0 \
      "$(grep -c 'Foreign key not created: ' "${log8}" || true)"

echo "OK"
