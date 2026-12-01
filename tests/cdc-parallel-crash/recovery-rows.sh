#!/bin/bash
set -euo pipefail

if [ -n "${PGCOPYDB_TEST_BINARY_DIR:-}" ]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

case ${CASE:-} in
    zero-row) workers=3 ;;
    wait-peer) workers=2 ;;
    *) echo 'Select zero-row or wait-peer' >&2; exit 1 ;;
esac

root=$(mktemp -d "${TMPDIR:-/tmp}/recovery-rows.XXXXXX")
dir=${root}/work
log=${root}/clone.log
schema=rr_${RANDOM}_${RANDOM}
slot=${schema}
pid='' group='' holders=()
export PGCOPYDB_APPLY_GROUP_TXNS=1

sql() { timeout 30s psql -XqAt -v ON_ERROR_STOP=1 -d "$@"; }
src() { sql "${PGCOPYDB_SOURCE_PGURI}" "$@"; }
tgt() { sql "${PGCOPYDB_TARGET_PGURI}" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
check() {
    printf '%s: expected [%s], found [%s]\n' "$1" "$2" "$3"
    [ "$2" = "$3" ] || fail "$1"
}

poll() {
    local what=$1 deadline=$((SECONDS + 40))
    shift
    until "$@"; do
        [ "${SECONDS}" -lt "${deadline}" ] || fail "timed out waiting for ${what}"
        sleep 0.1
    done
    printf 'Observed %s\n' "${what}"
}

release() {
    tgt -c "select pg_terminate_backend(pid) from pg_stat_activity
            where datname = current_database() and application_name = '${schema}_hold_$1'" >/dev/null
    if [ -n "${holders[$1]:-}" ]; then
        wait "${holders[$1]}" || true
        unset 'holders[$1]'
    fi
}

on_exit() {
    local code=$? id
    trap - EXIT
    for id in "${!holders[@]}"; do release "${id}" || true; done
    if [ -n "${pid}" ]; then
        kill -TERM -- "-${group}" 2>/dev/null || true
    fi
    if [ "${code}" -ne 0 ]; then tail -n 60 "${log}" >&2 || true; fi
    exit "${code}"
}
trap on_exit EXIT

holder_ready() {
    [ "$(tgt -c "select count(*) from pg_stat_activity where datname = current_database()
                  and application_name = '${schema}_hold_$1' and wait_event = 'PgSleep'")" = 1 ]
}

hold() {
    PGAPPNAME="${schema}_hold_$1" sql "${PGCOPYDB_TARGET_PGURI}" -c begin \
        -c "select id from ${schema}.gate where id = $1 for update" \
        -c 'select pg_sleep(120)' > "${root}/holder-$1.log" 2>&1 &
    holders[$1]=$!
    poll "the target holder for gate $1" holder_ready "$1"
}

blocked() {
    [ "$(tgt -c "select count(*) from pg_stat_activity a join pg_stat_activity h
          on h.pid = any(pg_blocking_pids(a.pid)) where a.datname = current_database()
            and h.application_name = '${schema}_hold_$1'
            and a.application_name like 'pgcopydb[%] follow apply $2'")" = 1 ]
}

owns_group() { [ "$(ps -o pgid= -p "${pid}" | tr -d ' ')" = "${group}" ]; }

launch() {
    setsid pgcopydb "$@" --dir "${dir}" --wal-workers "${workers}" --slot-name "${slot}" \
        --origin "${slot}" --filters "${root}/filters.ini" --debug > "${log}" 2>&1 &
    pid=$!
    group=${pid}
    poll 'the isolated follow process group' owns_group
}

clone_ready() {
    grep -qF 'Started single-slot dispatch process' "${log}" &&
        [ "$(tgt -c "select count(*) from ${schema}.gate" 2>/dev/null)" = 6 ]
}

ended() { ! kill -0 "${pid}" 2>/dev/null; }

no_workers() {
    local code=0
    pgrep -g "${group}" -x pgcopydb > /dev/null || code=$?
    [ "${code}" -lt 2 ] || fail 'could not inspect the follow process group'
    [ "${code}" -eq 1 ]
}

finish() {
    poll 'follow to exit' ended
    result=0
    wait "${pid}" || result=$?
    pid=''
    poll 'all follow processes to be reaped' no_workers
}

slot_settled() {
    [ "$(src -c "select count(*) from pg_replication_slots where slot_name = '${slot}'
                  and database = current_database() and plugin = 'pgoutput' and not active")" = 1 ]
}

interrupt() {
    kill -TERM -- "-${group}"
    finish
    [ "${result}" -ne 0 ] || fail 'the interrupted follow reported success'
    poll 'the pgoutput slot to become inactive' slot_settled
}

txn() { src -c "begin; select pg_current_xact_id()::xid; $1; commit"; }

record() {
    pgcopydb list spool --dir "${dir}" --json |
        jq -er --arg xid "$1" '[.[] | select((.xid|tostring) == $xid)] |
            if length == 1 then .[0] | [.segment, .seq, .end_lsn] | @tsv else empty end'
}

recorded() { record "$1" >/dev/null 2>&1; }

assignment() {
    local entry segment wanted file
    entry=$(record "$1") || return 1
    read -r segment wanted _ <<< "${entry}"
    file=${dir}/cdc/${segment}.asg
    [ -f "${file}" ] || return 1
    od -An -tu1 -v "${file}" | awk -v wanted="${wanted}" '
        { for (i = 1; i <= NF; i++) byte[++size] = $i }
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

assigned() { assignment "$1" >/dev/null 2>&1; }
origin() { tgt -c "select pg_replication_origin_progress('${slot}$1', true)"; }
replay() { pgcopydb stream sentinel get --replay-lsn --dir "${dir}"; }

peer_row() {
    [ "$(tgt -c "select count(*) from ${schema}.events where id = $1 and value = '$2'")" = 1 ]
}

seed() {
    src <<SQL
create schema ${schema};
create table ${schema}.gate (id int primary key, value int not null);
insert into ${schema}.gate select id, 0 from generate_series(0, 5) id;
create table ${schema}.events (id int not null, value text not null);
alter table ${schema}.events replica identity full;
insert into ${schema}.events values (0, 'seed'), (0, 'seed');
create table ${schema}.excluded (id int primary key, value text not null);
insert into ${schema}.excluded values (1, 'excluded at clone');
SQL
    printf '[include-only-table]\n%s.gate\n%s.events\n%s.excluded\n[exclude-table-data]\n%s.excluded\n' \
        "${schema}" "${schema}" "${schema}" "${schema}" > "${root}/filters.ini"
    launch clone --follow
    poll 'the clone to enable dispatch' clone_ready
    check 'excluded preexisting target row count' 0 "$(tgt -c "select count(*) from ${schema}.excluded")"
}

zero_row() {
    local zero zero_lsn next current prior observed
    hold 0
    src -c "update ${schema}.gate set value = 1 where id = 0"
    poll 'worker 0 to hold W' blocked 0 0

    hold 1
    prior=$(origin _w1)
    zero=$(txn "update ${schema}.excluded set value = 'updated' where id = 1;
                delete from ${schema}.excluded where id = 1")
    poll 'zero-row group to be indexed' recorded "${zero}"
    zero_lsn=$(record "${zero}" | cut -f3)
    check 'indexed zero-row group follows the worker origin' t \
        "$(src -c "select '0/0'::pg_lsn < '${prior}'::pg_lsn and '${prior}'::pg_lsn < '${zero_lsn}'::pg_lsn")"
    poll 'zero-row group assignment' assigned "${zero}"
    check 'zero-row group worker' 1 "$(assignment "${zero}")"
    src -c "update ${schema}.gate set value = 1 where id = 1"
    poll 'worker 1 to reach its next group' blocked 1 1
    observed=$(origin _w1)
    [[ ${observed} == "${prior}" || ${observed} == "${zero_lsn}" ]] ||
        fail "unexpected zero-row worker origin ${observed} (prior ${prior}, commit ${zero_lsn})"
    check 'acknowledged zero-row group advanced its origin' "${zero_lsn}" "${observed}"
    current=$(replay)
    check 'the replay watermark is below the acknowledged group' t \
        "$(src -c "select '${current}'::pg_lsn < '${zero_lsn}'::pg_lsn")"

    next=$(txn "insert into ${schema}.excluded values (1, 'inserted after zero-row group');
                insert into ${schema}.events values (2, 'peer committed')")
    poll 'same-key reinsert assignment' assigned "${next}"
    check 'same-key reinsert worker' 2 "$(assignment "${next}")"
    poll 'worker 2 to commit the same-key insert' peer_row 2 'peer committed'
    blocked 0 0 || fail 'worker 0 released before the peer commit'
    interrupt
    check 'same-key insert survived interruption' 'inserted after zero-row group' \
        "$(tgt -c "select value from ${schema}.excluded where id = 1")"
    release 0
    release 1
}

wait_peer() {
    local first peer late first_lsn peer_lsn late_lsn
    hold 0
    first=$(txn "update ${schema}.gate set value = 1 where id = 0;
                insert into ${schema}.events values (1, 'held')")
    poll 'worker 0 to be blocked before its keyless insert' blocked 0 0
    peer=$(txn "insert into ${schema}.events values (2, 'peer committed')")
    poll 'worker 1 to commit on the same keyless table' peer_row 2 'peer committed'
    check 'blocked keyless insert belongs to worker 0' 0 "$(assignment "${first}")"
    check 'committed keyless peer belongs to worker 1' 1 "$(assignment "${peer}")"
    first_lsn=$(record "${first}" | cut -f3)
    peer_lsn=$(record "${peer}" | cut -f3)
    blocked 0 0 || fail 'worker 0 released before keyless peer progress'

    hold 1
    src -c "update ${schema}.gate set value = value + 1 where id in (1, 2)"
    poll 'worker 1 to block while anchoring the dependency' blocked 1 1
    src -c "update ${schema}.gate set value = value + 1 where id in (1, 3)"
    late=$(txn "update ${schema}.gate set value = value + 1 where id in (2, 3);
                update ${schema}.events set value = 'changed after wait' where id = 1")
    poll 'the waiting keyless assignment' assigned "${late}"
    check 'worker 1 waits for worker 0' '1:0' "$(assignment "${late}")"
    release 1
    poll 'the peer anchor to commit ahead of the wait' peer_anchor_committed
    blocked 0 0 || fail 'worker 0 released before the dependency wait'
    late_lsn=$(record "${late}" | cut -f3)
    check 'checkpoint and durable worker origins bracket the pending dependency' t \
        "$(tgt -c "select '$(replay)'::pg_lsn < '${first_lsn}'::pg_lsn
                      and pg_replication_origin_progress('${slot}', true) < '${first_lsn}'::pg_lsn
                      and pg_replication_origin_progress('${slot}_w1', true) >= '${peer_lsn}'::pg_lsn
                      and pg_replication_origin_progress('${slot}_w1', true) < '${late_lsn}'::pg_lsn")"
    check 'dependent change has not run' 0 \
        "$(tgt -c "select count(*) from ${schema}.events where id = 1")"
    interrupt
    check 'committed keyless peer row survived interruption' 1 \
        "$(tgt -c "select count(*) from ${schema}.events where id = 2")"
    release 0
    src -c "delete from ${schema}.excluded where id = 1"
}

peer_anchor_committed() {
    [ "$(tgt -c "select value from ${schema}.gate where id = 3")" = 1 ]
}

resume() {
    local end start flush table query before after
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    log=${root}/resumed.log
    launch follow --resume --not-consistent --endpos "${end}"
    src -c "select pg_logical_emit_message(false, '${schema}', 'past endpos')" > /dev/null
    finish
    check 'resumed follow exit' 0 "${result}"
    grep -qF "Follow mode is now done, ${workers} WAL workers reached endpos" "${log}" ||
        fail 'the supervisor did not finish every worker'
    poll 'the finished pgoutput slot to become inactive' slot_settled
    start=$(pgcopydb stream sentinel get --startpos --dir "${dir}")
    flush=$(pgcopydb stream sentinel get --flush-lsn --dir "${dir}")
    check 'source confirmation stays within the durable receive interval' t \
        "$(src -c "select count(*) = 1 and bool_and(confirmed_flush_lsn between '${start}'::pg_lsn and '${flush}'::pg_lsn)
                  from pg_replication_slots where slot_name = '${slot}' and database = current_database()
                    and plugin = 'pgoutput' and not active")"
    check 'every origin reached endpos' t \
        "$(tgt -c "select count(*) = ${workers} and bool_and(remote_lsn >= '${end}'::pg_lsn)
                  from pg_replication_origin_status where external_id = '${slot}'
                     or external_id ~ '^${slot}_w[12]$'")"
    for table in events gate excluded; do
        query="select row_to_json(r)::text collate \"C\" from ${schema}.${table} r order by 1"
        before=$(src -c "${query}")
        after=$(tgt -c "${query}")
        check "exact replicated rows in ${table}" "${before}" "${after}"
    done
    pgcopydb stream cleanup --dir "${dir}" --slot-name "${slot}" --origin "${slot}" \
        > "${root}/cleanup.log" 2>&1 || { cat "${root}/cleanup.log" >&2; fail 'stream cleanup failed'; }
}

echo "=== ${CASE} (${root})"
poll 'source database readiness' pg_isready -q -t 2 -d "${PGCOPYDB_SOURCE_PGURI}"
poll 'target database readiness' pg_isready -q -t 2 -d "${PGCOPYDB_TARGET_PGURI}"
seed
"${CASE//-/_}"
resume
echo "PASS: ${CASE}"
