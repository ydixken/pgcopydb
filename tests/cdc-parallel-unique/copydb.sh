#!/bin/bash
set -euo pipefail

if [ -n "${PGCOPYDB_TEST_BINARY_DIR:-}" ]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi
export PGCOPYDB_APPLY_GROUP_TXNS=1

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}

sql() { timeout 30s psql -XqAt -v ON_ERROR_STOP=1 -d "$@"; }
src() { sql "${SRC}" "$@"; }
tgt() { sql "${TGT}" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
check() {
    echo "$1: want [$2] got [$3]"
    [ "$2" = "$3" ] || fail "$1"
}

await() {
    local description=$1 deadline=$((SECONDS + 30))
    shift
    until "$@"; do
        test "${SECONDS}" -lt "${deadline}" || fail "timed out waiting for ${description}"
        sleep 0.1
    done
    echo "Observed ${description}"
}

schema() {
    sql "$1" <<'SQL'
drop schema if exists uq cascade;
create schema uq;
create extension if not exists citext;
create table uq.gate (id integer primary key, value integer not null default 0);
insert into uq.gate (id) select generate_series(0, 5);
create table uq.entries (id integer primary key, value text not null unique);
create table uq.other_entries (like uq.entries including all);
create table uq.ranges (id integer primary key, value int4range not null, exclude using gist (value with &&));
create table uq.local_entries (bucket integer, id integer, value text not null,
                               primary key (bucket, id)) partition by list (bucket);
create table uq.local1 partition of uq.local_entries for values in (1);
create table uq.local2 partition of uq.local_entries for values in (2);
create unique index local1_value on uq.local1 (value);
create table uq.names (value citext primary key, id integer not null);
SQL
}

holder_active() {
    [ "$(tgt -c "select count(*) from pg_stat_activity where application_name = 'uq_hold_$1' and wait_event = 'PgSleep'")" = 1 ]
}

# Keep the lock off the constrained table so PostgreSQL itself does not order the claim.
hold() {
    PGAPPNAME="uq_hold_$1" psql -XqAt -v ON_ERROR_STOP=1 -d "${TGT}" \
        -c 'begin' -c "select id from uq.gate where id = $1 for update" \
        -c 'select pg_sleep(600)' > "${root}/holder-$1.log" 2>&1 &
    holders[$1]=$!
    await "the holder of gate $1" holder_active "$1"
}

blocked() {
    [ "$(tgt -c "select count(*) from pg_stat_activity waiter join pg_stat_activity holder on holder.pid = any(pg_blocking_pids(waiter.pid)) where holder.application_name = 'uq_hold_$1'")" = 1 ]
}

release() {
    tgt -c "select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'uq_hold_$1'" > /dev/null
    if [ -n "${holders[$1]:-}" ]; then
        wait "${holders[$1]}" || true
        unset 'holders[$1]'
    fi
}

cleanup() {
    local status=$? h attempt
    trap - EXIT
    for h in 0 1; do
        if [ -n "${holders[$h]:-}" ]; then release "$h" || true; fi
    done
    if [ -n "${pid}" ]; then
        kill -TERM "${pid}" 2>/dev/null || true
        for ((attempt = 0; attempt < 50; attempt++)); do
            kill -0 "${pid}" 2>/dev/null || break
            sleep 0.1
        done
        kill -KILL -- "-${group}" 2>/dev/null || true
        wait "${pid}" || true
    fi
    if [ -s "${dir}/schema/source.db" ]; then
        if ! timeout 20s pgcopydb stream cleanup --dir "${dir}" > "${root}/cleanup.log" 2>&1; then
            cat "${root}/cleanup.log" >&2
            if [ "${status}" -eq 0 ]; then fail 'replication cleanup failed'; fi
        fi
    fi
    if [ "${status}" -ne 0 ] && [ -f "${log}" ]; then tail -n 55 "${log}" >&2; fi
    if [ "${status}" -eq 0 ]; then echo "PASS: ${scenario}"; fi
    exit "${status}"
}

started() {
    kill -0 "${pid}" 2>/dev/null || fail 'follow exited during setup'
    [ "$(src -c "select count(*) from pg_replication_slots where slot_name = 'pgcopydb' and active")" = 1 ]
}

owns_group() { [ "$(ps -o pgid= -p "${pid}" | tr -d ' ')" = "${group}" ]; }

launch() {
    setsid pgcopydb follow --wal-workers 2 --dir "${dir}" "$@" > "${log}" 2>&1 &
    pid=$!
    group=${pid}
    await 'the follow process group' owns_group
}

start() {
    launch
    await 'the source receiver' started
    pgcopydb stream sentinel set apply --dir "${dir}" > /dev/null
}

ended() { ! kill -0 "${pid}" 2>/dev/null; }
no_workers() {
    local result=0
    pgrep -g "${group}" -x pgcopydb >/dev/null || result=$?
    [ "${result}" -lt 2 ] || fail 'could not inspect the follow process group'
    [ "${result}" -eq 1 ]
}
finish() {
    await 'follow to exit' ended
    status=0
    wait "${pid}" || status=$?
    pid=''
    await 'the follow processes to be reaped' no_workers
}

endpos() {
    pgcopydb stream sentinel set endpos --current --dir "${dir}" > /dev/null
    src -c "select pg_logical_emit_message(false, 'unique-fixture', 'past endpos')" > /dev/null
}

# Read complete .asg records only. The fixture needs the worker and wait IDs.
assignment() {
    local files=("${dir}"/cdc/*.asg)
    test -r "${files[0]}" || return 1
    od -An -v -tu1 "${files[@]}" | awk -v wanted="$1" '
        {
            for (field = 1; field <= NF; field++) byte[++size] = $field
        }
        END {
            for (i = 1; i + 26 <= size; i += record_size) {
                waits = byte[i + 18]
                record_size = 27 + 9 * waits
                if (i + record_size - 1 > size) break
                seq = 0
                for (j = 0; j < 8; j++) seq = seq * 256 + byte[i + j]
                if (seq == wanted) {
                    printf "%d", byte[i + 16]
                    for (j = 0; j < waits; j++) printf ":%d", byte[i + 23 + 9 * j]
                    printf "\n"
                    exit 0
                }
            }
            exit 1
        }'
}

assigned() { assignment "$1" > /dev/null; }

source_txn() { src -c "begin; $1; commit"; }

# The two peer transactions leave different last-writer keys. Their two votes
# place the later claim on worker 1 even when the constrained table votes for 0.
peer_anchors() {
    source_txn 'update uq.gate set value = value + 1 where id in (1, 2)'
    await 'the first peer anchor to block' blocked 1
    source_txn 'update uq.gate set value = value + 1 where id in (1, 3)'
}

peer_ahead() {
    [ "$(tgt -c 'select value from uq.gate where id = 3')" = 1 ] && blocked 0
}

apply_backends() {
    apply_sessions=$(tgt -c "select json_agg(pid order by pid)
        from pg_stat_activity where datname = current_database()
          and (application_name like 'pgcopydb[%] follow apply 0' or
               application_name like 'pgcopydb[%] follow apply 1')
        having count(distinct application_name) = 2") ||
        fail 'could not inspect target apply backends'
    test -n "${apply_sessions}"
}

target_errors() {
    local states=$1 constraint=${2:-} worker=${3:-[01]} lines
    lines=$(tgt -c "select pg_read_file('${error_file}', ${error_offset},
                  (pg_stat_file('${error_file}')).size - ${error_offset})") ||
        fail 'could not read the target PostgreSQL JSON log'
    jq -c --arg database "${target_database}" --arg states "${states}" \
       --arg constraint "${constraint}" --arg worker "${worker}" \
       --argjson sessions "${apply_sessions}" '
        select(.dbname == $database and .error_severity == "ERROR" and
               (.pid as $pid | $sessions | index($pid) != null) and
               (.application_name | test("^pgcopydb\\[[0-9]+\\] follow apply " + $worker + "$")) and
               (.state_code | test("^(" + $states + ")$")) and
               ($constraint == "" or (.message | contains("\"" + $constraint + "\""))))
        | {pid, application_name, state_code, message}' <<< "${lines}" ||
        fail 'could not parse the target PostgreSQL JSON log'
}

has_target_error() {
    local errors
    errors=$(target_errors "$@") || exit $?
    [ -n "${errors}" ] || return 1
    printf '%s\n' "${errors}"
}

no_target_constraint_error() {
    if has_target_error '23505|23P01|40P01'; then fail "$1"; fi
}

compare() {
    local table query source_rows target_rows
    for table in gate entries other_entries ranges local_entries names; do
        query="select row_to_json(t)::text collate \"C\" from uq.${table} t order by 1"
        source_rows=$(src -c "${query}")
        target_rows=$(tgt -c "${query}")
        check "source and target rows in uq.${table}" "${source_rows}" "${target_rows}"
    done
}

ordered() {
    local phase=$1 state=$2 constraint=$3 later=$4
    shift 4
    local stmt n=0 order
    hold 0
    hold 1
    for stmt in "$@"; do
        n=$((n + 1))
        source_txn "update uq.gate set value = value + 1 where id = 0; ${stmt}"
    done
    await 'the releasing or first claiming worker to block' blocked 0
    await 'the last transaction on the first worker' assigned "${n}"
    check 'first worker assignment' 0 "$(assignment "${n}")"

    peer_anchors
    await 'both apply backends' apply_backends
    source_txn "update uq.gate set value = value + 1 where id in (2, 3); ${later}"
    n=$((n + 3))
    await 'the final claim assignment' assigned "${n}"
    order=$(assignment "${n}")
    case ${order} in
        1|1:0) ;;
        *) fail "final claim was assigned to the wrong worker: ${order}" ;;
    esac
    echo "Final claim assignment [${order}]"
    release 1

    if [ "${order}" = 1 ]; then
        if [ "${phase}" = release ]; then
            await 'the constraint SQLSTATE' has_target_error "${state}" "${constraint}" 1
            release 0
            finish
            [ "${status}" -ne 0 ] || fail 'unordered release exited successfully'
        else
            await 'the unguarded peer claim to commit ahead' "$claim_landed"
            blocked 0 || fail 'the first claim was not paused when its peer committed'
            endpos
            release 0
            finish
            [ "${status}" -ne 0 ] || fail 'unordered claim exited successfully'
            await 'the uniqueness SQLSTATE' has_target_error 23505 "${constraint}" 0
        fi
        fail "missing ${phase} table key allowed a constraint error"
    fi

    await 'peer progress while the first worker is still blocked' peer_ahead
    endpos
    release 0
    finish
    check 'ordered follow exit' 0 "${status}"
    no_target_constraint_error 'ordered apply failed a target constraint'
    compare
}

final_entry_landed() { [ "$(tgt -c 'select count(*) from uq.entries where id = 2')" = 1 ]; }
final_local_landed() { [ "$(tgt -c 'select count(*) from uq.local_entries where id = 2')" = 1 ]; }
final_name_landed() { [ "$(tgt -c 'select count(*) from uq.names where id = 2')" = 1 ]; }

release_unique() {
    ordered release 23505 entries_value_key "insert into uq.entries values (2, 'key')" \
            'delete from uq.entries where id = 1'
}

release_exclusion() {
    ordered release 23P01 ranges_value_excl "insert into uq.ranges values (2, '[3,8)')" \
            'delete from uq.ranges where id = 1'
}

release_paired() {
    hold 0
    hold 1
    source_txn 'update uq.gate set value = 1 where id in (0, 2); delete from uq.entries where id = 1'
    await 'the first release to block' blocked 0
    source_txn 'update uq.gate set value = 1 where id in (1, 3); delete from uq.other_entries where id = 1'
    await 'the second release to block' blocked 1
    await 'both apply backends' apply_backends

    source_txn 'update uq.gate set value = value + 1 where id in (0, 4)'
    source_txn 'update uq.gate set value = value + 1 where id in (1, 5)'
    source_txn "update uq.gate set value = value + 1 where id in (2, 4); insert into uq.other_entries values (2, 'key')"
    source_txn "update uq.gate set value = value + 1 where id in (3, 5); insert into uq.entries values (2, 'key')"
    await 'both crossed claims to be assigned' assigned 6
    check 'first paused release worker' 0 "$(assignment 1)"
    check 'second paused release worker' 1 "$(assignment 2)"
    check 'first worker waits for the peer release' '0:1' "$(assignment 5)"
    check 'second worker waits for the peer release' '1:0' "$(assignment 6)"

    release 1
    await 'the peer release to commit while the first remains blocked' peer_ahead
    endpos
    release 0
    finish
    check 'paired release follow exit' 0 "${status}"
    no_target_constraint_error 'paired release hit a target constraint or deadlock'
    compare
}

claim_unique() {
    claim_landed=final_entry_landed
    ordered claim 23505 entries_value_key "insert into uq.entries values (2, 'key')" \
            "insert into uq.entries values (1, 'key')" 'delete from uq.entries where id = 1'
}

claim_handover() {
    claim_landed=final_entry_landed
    ordered claim 23505 entries_value_key "insert into uq.entries values (2, 'key')" \
            "insert into uq.entries values (1, 'key')" 'delete from uq.entries where id = 1' \
            "insert into uq.entries values (3, 'key')" 'delete from uq.entries where id = 3'
}

claim_partition() {
    claim_landed=final_local_landed
    ordered claim 23505 local1_value "insert into uq.local_entries values (1, 2, 'key')" \
            "insert into uq.local_entries values (1, 1, 'key')" \
            'delete from uq.local_entries where bucket = 1 and id = 1'
}

claim_citext() {
    claim_landed=final_name_landed
    ordered claim 23505 names_pkey "insert into uq.names values ('bob', 2)" \
            "insert into uq.names values ('Bob', 1)" "delete from uq.names where value = 'Bob'"
}

conflict() {
    tgt -c "insert into uq.entries values (9, 'key')"
    hold 0
    source_txn "update uq.gate set value = 1 where id = 0; insert into uq.entries values (1, 'key')"
    await 'the conflicting worker to block' blocked 0
    source_txn 'update uq.gate set value = 1 where id = 3'
    await 'the peer to commit before the conflicting worker continues' peer_ahead
    await 'both apply backends' apply_backends
    endpos
    release 0
    finish
    if [ "${status}" -eq 0 ]; then
        grep -qF 'Follow mode is now done, 2 WAL workers reached endpos' "${log}" ||
            fail 'conflicting apply exited without a finish'
        check 'the real source row is missing after the reported finish' 0 \
              "$(tgt -c 'select count(*) from uq.entries where id = 1')"
        fail 'worker reported done with a missing row after a conflict'
    fi
    await 'the real uniqueness SQLSTATE' has_target_error 23505 entries_value_key 0
    tgt -c 'delete from uq.entries where id = 9'
    log=${root}/resume.log
    launch --resume --not-consistent
    src -c "select pg_logical_emit_message(false, 'unique-fixture', 'resume past endpos')" > /dev/null
    finish
    check 'resumed follow exit' 0 "${status}"
    compare
}

run_case() (
    local cursor
    scenario=$1
    root=$(mktemp -d "${TMPDIR:-/tmp}/unique-${scenario}.XXXXXX")
    dir=${root}/work
    log=${root}/follow.log
    pid=''
    group=''
    holders=()
    trap cleanup EXIT
    echo "=== ${scenario} (${root})"
    schema "${SRC}"
    schema "${TGT}"
    case ${scenario} in
        release-unique) sql "${SRC}" -c "insert into uq.entries values (1, 'key')"
                        sql "${TGT}" -c "insert into uq.entries values (1, 'key')" ;;
        release-exclusion) sql "${SRC}" -c "insert into uq.ranges values (1, '[1,5)')"
                           sql "${TGT}" -c "insert into uq.ranges values (1, '[1,5)')" ;;
        release-paired)
            for uri in "${SRC}" "${TGT}"; do
                sql "${uri}" -c "insert into uq.entries values (1, 'key'); insert into uq.other_entries values (1, 'key')"
            done
            # Keep releases in open groups long enough for the crossed waits to close them.
            export PGCOPYDB_APPLY_GROUP_TXNS=100 PGCOPYDB_APPLY_GROUP_MS=10000
            ;;
    esac
    cursor=$(tgt -F $'\t' -c "select pg_current_logfile('jsonlog'),
                  (pg_stat_file(pg_current_logfile('jsonlog'))).size, current_database()") ||
        fail 'could not locate the target PostgreSQL JSON log'
    IFS=$'\t' read -r error_file error_offset target_database <<< "${cursor}"
    [[ -n ${error_file} && ${error_offset} =~ ^[0-9]+$ && -n ${target_database} ]] ||
        fail 'target PostgreSQL JSON log is missing'
    start
    "${scenario//-/_}"
)

pgcopydb --version
pgcopydb ping
for scenario in ${CASE:-all}; do
    case ${scenario} in
        all)
            for one in release-unique release-exclusion release-paired claim-unique claim-handover claim-partition claim-citext conflict; do
                run_case "${one}"
            done ;;
        release-unique|release-exclusion|release-paired|claim-unique|claim-handover|claim-partition|claim-citext|conflict)
            run_case "${scenario}" ;;
        *) fail "unknown case ${scenario}" ;;
    esac
done
