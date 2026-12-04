#! /bin/bash

set -x
set -euo pipefail

# --skip-fk-validation creates every foreign key NOT VALID, which skips the
# scan of the rows that were just copied: the constraint is on the target and
# enforces new writes, the rows already there stay unchecked. Where
# Postgres refuses NOT VALID, on a partitioned table before 18, the foreign key
# is created with its scan and reported. No row violates anything here, so both
# directions exit 0 and nothing may reach the violation report.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }

# logged pattern file: yes when the log matches pattern
logged() { grep -qE "$1" "$2" && echo yes || echo no; }

# exists path: yes when the file is there
exists() { test -f "$1" && echo yes || echo no; }

# force_post_data dir: make the next run do post-data again. A label that stops
# matching would leave the timing set and skip the step, and every assertion
# about that step would then pass over a run that never made it.
force_post_data() {
    check 'the Finalize Schema timing is cleared' 1 \
          "$(sqlite3 -init /dev/null -batch "$1/schema/source.db" \
               "update timings set done_time_epoch = null
                  where label = 'Finalize Schema'; select changes()")"
}

# fkey name table: convalidated of one foreign key, or missing. A partitioned
# table carries the same conname on every partition, hence the conrelid.
fkey() {
    sql "${TGT}" -c "select coalesce((select convalidated::text from pg_constraint
                       where contype = 'f' and conname = '$1'
                         and conrelid = '$2'::regclass), 'missing')"
}

# fkeys: every foreign key of the target with its convalidated flag. The counts
# in the log cannot tell a key this run created from one it found already there,
# so the catalog of the target is the only honest answer.
fkeys() {
    sql "${1:-${TGT}}" -c "select string_agg(conrelid::regclass || ' ' || conname ||
                                       '=' || convalidated, ' '
                                       order by conrelid::regclass::text, conname)
                       from pg_constraint where contype = 'f'"
}

# counts uri: one row per table of the fks schema, to compare source to target
counts() {
    sql "$1" -c "select string_agg(t || '=' || n, ' ' order by t) from (
                   select 'parent' t, count(*) n from fks.parent
                   union all select 'child', count(*) from fks.child
                   union all select 'ok', count(*) from fks.ok
                   union all select 'nv', count(*) from fks.nv
                   union all select 'pt', count(*) from fks.pt
                   union all select 'q', count(*) from fks.q) x"
}

pgcopydb ping

sql "${SRC}" -1 -f /usr/src/pgcopydb/source.sql

# Postgres 18 creates a NOT VALID foreign key on a partitioned table, 13 to 17
# refuse it with 42809, and the foreign key is created with its scan instead
if [ "$(sql "${TGT}" -c 'show server_version_num')" -ge 180000 ]; then
    want_pt=false action_pt='not valid' want_unvalidated=5 want_scanned=0
else
    want_pt=true action_pt='validated' want_unvalidated=4 want_scanned=1
fi

# nv_parent_fk is NOT VALID in both directions: the source holds it that way
skipped="fks.child child_parent_fk=false fks.nv nv_parent_fk=false"
skipped="${skipped} fks.ok ok_pid_fkey=false"
skipped="${skipped} fks.pt pt_parent_fk=${want_pt} fks.pt_1 pt_parent_fk=${want_pt}"
skipped="${skipped} fks.q fk ADD CONSTRAINT x=false fks.q fk NOT VALID yet=false"

validated="fks.child child_parent_fk=true fks.nv nv_parent_fk=false"
validated="${validated} fks.ok ok_pid_fkey=true"
validated="${validated} fks.pt pt_parent_fk=true fks.pt_1 pt_parent_fk=true"
validated="${validated} fks.q fk ADD CONSTRAINT x=true fks.q fk NOT VALID yet=true"

#
# with the flag: every foreign key the source holds valid arrives NOT VALID
#
dir=/tmp/fk-skip
log=/tmp/fk-skip.log
report="${dir}/schema/fkeys-unvalidated.json"
rc=0
pgcopydb clone --dir "${dir}" --drop-if-exists --no-owner --skip-fk-validation \
    > "${log}" 2>&1 || rc=$?
cat "${log}"
check 'clone exit code' 0 "${rc}"
check 'the foreign keys of the target' "${skipped}" "$(fkeys)"
check 'the data arrived' "$(counts "${SRC}")" "$(counts "${TGT}")"
check 'the comment of a foreign key created NOT VALID' 'a child needs a parent' \
      "$(sql "${TGT}" -c "select obj_description(oid, 'pg_constraint')
                            from pg_constraint where conname = 'child_parent_fk'")"

cat "${report}"
check 'reported foreign keys' 5 "$(wc -l < "${report}")"
check 'action on fks.child' 'not valid' \
      "$(grep child_parent_fk "${report}" | jq -r .action)"
check 'action on fks.ok' 'not valid' \
      "$(grep ok_pid_fkey "${report}" | jq -r .action)"
check 'action on fks.pt' "${action_pt}" \
      "$(grep pt_parent_fk "${report}" | jq -r .action)"
check 'the name that holds NOT VALID is skipped, not scanned' 'not valid' \
      "$(grep 'fk NOT VALID yet' "${report}" | jq -r .action)"
check 'the name that holds ADD CONSTRAINT is skipped' 'not valid' \
      "$(grep 'fk ADD CONSTRAINT x' "${report}" | jq -r .action)"
check 'the foreign key the source holds NOT VALID is not reported' 0 \
      "$(grep -c nv_parent_fk "${report}" || true)"
if [ "${action_pt}" = validated ]; then
    check 'the refused skip names its SQLSTATE' 42809 \
          "$(grep pt_parent_fk "${report}" | jq -r .sqlstate)"
fi

# the consuming operator classifies log lines, so this line is a contract: two
# counts and the path last, and never the line about violated rows, which would
# report a data defect that this source does not have
check 'the summary line counts what the mode did' yes \
      "$(logged "Foreign keys created without validation: ${want_unvalidated} created NOT VALID, ${want_scanned} validated because PostgreSQL refuses NOT VALID, see \"${report}\"" "${log}")"
check 'no violation is reported' 0 \
      "$(grep -c 'Foreign keys violated by rows of the target' "${log}" || true)"
check 'the violation report is not written' no \
      "$(exists "${dir}/schema/fkeys-violated.json")"

#
# a resume over a target that already holds those foreign keys NOT VALID: the
# lookup finds them, so the pass creates nothing and reports nothing again
#
force_post_data "${dir}"

log2=/tmp/fk-skip-again.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
         --skip-fk-validation > "${log2}" 2>&1 || rc=$?
cat "${log2}"
check 'resume exit code' 0 "${rc}"
check 'the foreign keys after the resume' "${skipped}" "$(fkeys)"
check 'the resume reports nothing again' 5 "$(wc -l < "${report}")"
# a resume creates nothing, and the summary line must still say how many
# foreign keys the target holds unvalidated, or absence reads as success
check 'the resume reports the state of the target' yes \
      "$(logged "Foreign keys created without validation: ${want_unvalidated} created NOT VALID, 0 validated because PostgreSQL refuses NOT VALID, see \"${report}\"" "${log2}")"

#
# the same work directory without the flag: our report says those keys were
# left NOT VALID on purpose, so they stay that way and intact data is never
# called broken. Without the flag the keys are not validated either.
#
force_post_data "${dir}"

log2b=/tmp/fk-skip-rerun-off.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
    > "${log2b}" 2>&1 || rc=$?
cat "${log2b}"
check 'rerun without the flag exit code' 0 "${rc}"
check 'the foreign keys after a rerun without the flag' "${skipped}" "$(fkeys)"
check 'the rerun writes no violation report' no \
      "$(exists "${dir}/schema/fkeys-violated.json")"
check 'the rerun says why it keeps them' yes \
      "$(logged 'Keeping foreign key fks child child_parent_fk .* left it so' "${log2b}")"
check 'the rerun claims no work of its own' 0 \
      "$(grep -c 'Foreign keys created without validation' "${log2b}" || true)"

#
# the same rule in the other direction: a foreign key the report does not name
# is one that an attempt left NOT VALID after it died, and that stays a
# violation. Dropping the line is how we get that state without a crash.
#
grep -v child_parent_fk "${report}" > /tmp/report-trimmed
cp /tmp/report-trimmed "${report}"
check 'the report lost exactly one line' 4 "$(wc -l < "${report}")"
force_post_data "${dir}"

log2c=/tmp/fk-skip-unrecorded.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
    > "${log2c}" 2>&1 || rc=$?
cat "${log2c}"
check 'an unrecorded NOT VALID key is still a violation' 'not valid' \
      "$(grep child_parent_fk "${dir}/schema/fkeys-violated.json" | jq -r .action)"
check 'and it says where it came from' \
      'a previous attempt created it NOT VALID' \
      "$(grep child_parent_fk "${dir}/schema/fkeys-violated.json" | jq -r .message)"
check 'a reported NOT VALID key does not fail the run' 0 "${rc}"

#
# a work directory whose report is gone, over a target that already holds those
# keys: the summary line sends its reader to that file, and the operator puts
# the path in a status field, so the count has to be backed by the file again
#
rm -f "${report}"
force_post_data "${dir}"

log2d=/tmp/fk-skip-report-gone.log
rc=0
pgcopydb clone --dir "${dir}" --resume --not-consistent --no-owner \
         --skip-fk-validation > "${log2d}" 2>&1 || rc=$?
cat "${log2d}"
check 'a lost report does not fail the run' 0 "${rc}"
check 'the report is written again' "${want_unvalidated}" "$(wc -l < "${report}")"
check 'and the summary line is backed by it' yes \
      "$(logged "Foreign keys created without validation: ${want_unvalidated} created NOT VALID, 0 validated because PostgreSQL refuses NOT VALID, see \"${report}\"" "${log2d}")"

#
# without the flag: the same foreign keys arrive validated
#
dir2=/tmp/fk-skip-off
log3=/tmp/fk-skip-off.log
rc=0
pgcopydb clone --dir "${dir2}" --drop-if-exists --no-owner > "${log3}" 2>&1 || rc=$?
cat "${log3}"
check 'the default exit code' 0 "${rc}"
check 'the foreign keys without the flag' "${validated}" "$(fkeys)"
check 'the default writes no report' no \
      "$(exists "${dir2}/schema/fkeys-unvalidated.json")"
check 'the default logs no summary line' 0 \
      "$(grep -c 'Foreign keys created without validation' "${log3}" || true)"

#
# the two contradict each other: the flag declines the check that the switch
# acts on, and no control flow can serve both. The parser refuses the pair
# rather than quietly serving one of them.
#
dir3=/tmp/fk-skip-and-fail
log4=/tmp/fk-skip-and-fail.log
rc=0
PGCOPYDB_FAIL_ON_FK_VIOLATION=true \
    pgcopydb clone --dir "${dir3}" --drop-if-exists --no-owner \
    --skip-fk-validation > "${log4}" 2>&1 || rc=$?
cat "${log4}"
check 'the pair is refused' 1 "${rc}"
check 'the refusal says why' yes \
      "$(logged 'Option --skip-fk-validation cannot be used with PGCOPYDB_FAIL_ON_FK_VIOLATION=true' "${log4}")"
check 'the refusal copies nothing' no "$(exists "${dir3}/schema/source.db")"

#
# copy db takes the option from the same parser and runs the same pass
#
dir6=/tmp/fk-skip-copy-db
log7=/tmp/fk-skip-copy-db.log
rc=0
pgcopydb copy db --dir "${dir6}" --drop-if-exists --no-owner \
    --skip-fk-validation > "${log7}" 2>&1 || rc=$?
cat "${log7}"
check 'copy db exit code' 0 "${rc}"
check 'the foreign keys after copy db' "${skipped}" "$(fkeys)"

#
# --all-databases builds one spec per database, so the flag has to be copied
# into each of them. Without that every foreign key arrives validated and
# nothing in the log says so, on the path with the most data.
#
createdb -h source -U postgres fks2
sql "${SRC%/*}/fks2" -1 -f /usr/src/pgcopydb/source.sql > /dev/null

sql "${TGT}" -c 'drop schema if exists fks cascade' > /dev/null
dropdb -h target -U postgres --if-exists fks2

dir5=/tmp/fk-skip-alldb
log6=/tmp/fk-skip-alldb.log
rc=0
pgcopydb clone --all-databases --dir "${dir5}" --no-owner --skip-collations \
         --skip-fk-validation > "${log6}" 2>&1 || rc=$?
cat "${log6}"
check 'all-databases exit code' 0 "${rc}"
check 'the foreign keys of the database it connected to' "${skipped}" "$(fkeys)"
check 'the foreign keys of the other database' "${skipped}" \
      "$(fkeys "${TGT%/*}/fks2")"

#
# a violation in a table that is not partitioned stays undetected in skip mode,
# and that is the point: NOT VALID succeeds, so nobody reads the rows and there
# is nothing to report. A later reader must not "fix" this into a violation.
#
sql "${SRC}" -c 'set session_replication_role = replica;
                 insert into fks.child values (100000, 999999, null)' > /dev/null

dir7=/tmp/fk-skip-unseen
log8=/tmp/fk-skip-unseen.log
rc=0
pgcopydb clone --dir "${dir7}" --drop-if-exists --no-owner --skip-fk-validation \
    > "${log8}" 2>&1 || rc=$?
cat "${log8}"
check 'a violation nobody reads exits 0' 0 "${rc}"
check 'the foreign keys with an orphan row' "${skipped}" "$(fkeys)"
check 'the orphan row arrived' 1 \
      "$(sql "${TGT}" -c 'select count(*) from fks.child where pid = 999999')"
check 'nothing is reported as violated' no \
      "$(exists "${dir7}/schema/fkeys-violated.json")"
check 'the log claims no violation' 0 \
      "$(grep -c 'Foreign keys violated by rows of the target' "${log8}" || true)"

#
# where the two mechanisms meet: a partitioned table whose rows violate the
# foreign key, before Postgres 18. NOT VALID is refused, the scan then finds
# the orphan, and the key ends in the violation report and in exit 122, not in
# ours. Our report means "we saved the check", the other one means "the data is
# broken", and a key that lands in both camps belongs in the second.
# Postgres 18 takes NOT VALID and never looks at the rows, so nothing is
# violated there and the run exits 0.
#
sql "${SRC}" -c 'set session_replication_role = replica;
                 insert into fks.pt values (5000, 888888)' > /dev/null

if [ "${want_pt}" = true ]; then
    want_rc5=122 want_pt5=missing want_unvalidated5=4
else
    want_rc5=0 want_pt5=false want_unvalidated5=5
fi

dir4=/tmp/fk-skip-violated
log5=/tmp/fk-skip-violated.log
report4="${dir4}/schema/fkeys-unvalidated.json"
violated4="${dir4}/schema/fkeys-violated.json"
rc=0
pgcopydb clone --dir "${dir4}" --drop-if-exists --no-owner --skip-fk-validation \
    > "${log5}" 2>&1 || rc=$?
cat "${log5}"
check 'exit code with a violated partitioned table' "${want_rc5}" "${rc}"
check 'the violated foreign key of the partitioned table' "${want_pt5}" \
      "$(fkey pt_parent_fk fks.pt)"
check 'the other foreign keys are still skipped' false \
      "$(fkey child_parent_fk fks.child)"
check 'our report holds only what we skipped' "${want_unvalidated5}" \
      "$(wc -l < "${report4}")"

if [ "${want_rc5}" -ne 0 ]; then
    cat "${violated4}"
    check 'the violation is reported as a violation' 'not created' \
          "$(grep pt_parent_fk "${violated4}" | jq -r .action)"
    check 'the violated foreign key is not in our report' 0 \
          "$(grep -c pt_parent_fk "${report4}" || true)"
    check 'the error line names the foreign key left out' yes \
          "$(logged 'Foreign key not created: .*pt_parent_fk' "${log5}")"
    check 'our summary line counts no refused skip' yes \
          "$(logged "Foreign keys created without validation: 4 created NOT VALID, 0 validated because PostgreSQL refuses NOT VALID, see \"${report4}\"" "${log5}")"
else
    check 'nothing is violated when NOT VALID is taken' no "$(exists "${violated4}")"
fi

echo "OK"
