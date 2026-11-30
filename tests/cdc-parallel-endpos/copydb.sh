#!/bin/bash

set -euo pipefail

if [ -n "${PGCOPYDB_TEST_BINARY_DIR:-}" ]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

root=$(mktemp -d /tmp/pgcopydb-parallel-endpos.XXXXXX)
fixture=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source_base=${PGCOPYDB_SOURCE_PGURI%/*}
target_base=${PGCOPYDB_TARGET_PGURI%/*}
far=FF/0
pid='' paused='' debugger='' log=''
result=0

sql() { timeout 30s psql -X -Atq -v ON_ERROR_STOP=1 -d "$@"; }
src() { sql "${PGCOPYDB_SOURCE_PGURI}" "$@"; }
tgt() { sql "${PGCOPYDB_TARGET_PGURI}" "$@"; }

fail() {
    if [ -n "${log}" ] && [ -f "${log}" ]; then
        tail -n 65 "${log}" >&2
    fi
    echo "FAIL: $*" >&2
    exit 1
}

check() {
    if [ "$2" != "$3" ]; then
        printf 'Expected [%s], found [%s]\n' "$2" "$3" >&2
        fail "$1"
    fi
    printf 'OK: %s [%s]\n' "$1" "$3"
}

on_exit() {
    local rc=$?
    trap - EXIT
    if [ -n "${debugger}" ]; then
        touch "${debug_release}"
        kill -TERM "${debugger}" 2>/dev/null || true
    fi
    if [ -n "${paused}" ]; then
        kill -CONT "${paused}" 2>/dev/null || true
    fi
    if [ -n "${pid}" ]; then
        kill -TERM "${pid}" 2>/dev/null || true
        pkill -TERM -x pgcopydb 2>/dev/null || true
    fi
    exit "${rc}"
}
trap on_exit EXIT

await() {
    local deadline=$(($1 + SECONDS)) description=$2
    shift 2
    until "$@"; do
        if [ -n "${pid}" ] && ! kill -0 "${pid}" 2>/dev/null; then
            fail "follow exited while waiting for ${description}"
        fi
        [ "${SECONDS}" -lt "${deadline}" ] || fail "${description}"
        sleep 0.1
    done
}

begin_case() {
    local db=e_${1//-/_}
    dir=${root}/$1
    slot=parallel_${1//-/_}
    export PGCOPYDB_SOURCE_PGURI=${source_base}/${db}
    export PGCOPYDB_TARGET_PGURI=${target_base}/${db}
    sql "${source_base}/postgres" -c "create database ${db}"
    sql "${target_base}/postgres" -c "create database ${db}"
    src -c 'create schema e' \
        -c 'create table e.a (id int primary key)' \
        -c 'create table e.b (id int primary key)'
    printf '\n=== %s\n' "$1"
}

start() {
    local label=$1
    shift
    log=${dir}-${label}.log
    pgcopydb "$@" --wal-workers 2 --slot-name "${slot}" --origin "${slot}" \
        --dir "${dir}" --verbose > "${log}" 2>&1 &
    pid=$!
}

process() { pgrep -f "^pgcopydb: follow${1:+ $1} *\$"; }

clone_running() {
    start clone clone --follow "$@"
    await 60 'dispatcher after clone' process dispatch > /dev/null
    initial=$(origin "${slot}_w1")
    [ -n "${initial}" ] || fail 'the second origin has no initial position'
    check 'workers have the same initial origin' "${initial}" "$(origin "${slot}")"
}

wait_run() {
    local deadline=$(($1 + SECONDS))
    result=124
    while kill -0 "${pid}" 2>/dev/null; do
        [ "${SECONDS}" -lt "${deadline}" ] || return
        sleep 0.1
    done
    result=0
    wait "${pid}" || result=$?
    pid=''
}

empty_process_list() {
    local rc=0
    pgrep -x pgcopydb > /dev/null || rc=$?
    [ "${rc}" -eq 1 ]
}

inactive_slot() {
    [ "$(src -c "select count(*) from pg_replication_slots where slot_name = '${slot}' and not active")" -eq 1 ]
}

settled() {
    await 15 'pgcopydb processes were not reaped' empty_process_list
    await 20 'the source slot was not released' inactive_slot
}

set_endpos() {
    pgcopydb stream sentinel set endpos --dir "${dir}" "$1" > "${dir}-endpos.log" 2>&1 ||
        { cat "${dir}-endpos.log"; fail 'could not set endpos'; }
}

origin() { tgt -c "select pg_replication_origin_progress('$1', true)"; }
origin_at() { [ "$(origin "$1")" = "$2" ]; }

origins_at() {
    check 'first origin at confirm' "$1" "$(origin "${slot}")"
    check 'second origin at confirm' "$1" "$(origin "${slot}_w1")"
}

catalog() { sqlite3 -readonly -init /dev/null -batch -noheader "${dir}/schema/source.db" "$1"; }
marker() { catalog "select run_end_lsn from pipeline_state where process_name = 'apply' and run_state = 'done'"; }

done_at() {
    check 'follow reached endpos' 0 "${result}"
    grep -qF "Follow mode is now done, 2 WAL workers reached endpos $1," "${log}" ||
        fail 'the supervisor did not report both workers done at the requested endpos'
    check 'durable finish marker' "$1" "$(marker)"
    origins_at "${2:-$1}"
    settled
}

unfinished() {
    if [ "${result}" -eq 0 ] || [ "${result}" -eq 124 ]; then
        fail "interrupted follow exited ${result}"
    fi
    settled
    check 'no durable finish marker after interruption' '' "$(marker)"
}

resume() {
    start resume follow --resume --not-consistent --endpos "$1"
    wait_run 90
}

compare_and_cleanup() {
    pgcopydb compare data --dir "${dir}-compare" > "${dir}-compare.log" 2>&1 ||
        { cat "${dir}-compare.log"; fail 'source and target data differed'; }
    pgcopydb stream cleanup --slot-name "${slot}" --origin "${slot}" --dir "${dir}" \
        > "${dir}-cleanup.log" 2>&1 ||
        { cat "${dir}-cleanup.log"; fail 'stream cleanup failed'; }
}

insert() { src -c "begin; select txid_current() & 4294967295; insert into e.$1 values ($2); commit"; }
target_has() { [ "$(tgt -c "select count(*) from e.$1 where id = $2")" -eq 1 ]; }
flush_lsn() { src -c 'select pg_current_wal_flush_lsn()'; }
compare_lsn() { src -c "select '$1'::pg_lsn $2 '$3'"; }

spool_record() {
    pgcopydb list spool --json --dir "${dir}" |
        jq -er --argjson xid "$1" '.[] | select(.xid == $xid) | [.segment, .seq, .end_lsn] | @tsv'
}

recorded() { spool_record "$1" > /dev/null 2>&1; }
commit_end() { local row; row=$(spool_record "$1"); printf '%s\n' "${row##*$'\t'}"; }

# Read the worker byte of a durable assignment for the indexed transaction.
assignment() {
    local row segment want file offset=0 seq byte
    local -a bytes
    row=$(spool_record "$1") || return 1
    read -r segment want _ <<< "${row}"
    file=${dir}/cdc/${segment}.asg
    [ -f "${file}" ] || return 1
    while read -ra bytes <<< "$(od -An -v -t u1 -j "${offset}" -N 19 "${file}" | xargs)" &&
          [ "${#bytes[@]}" -eq 19 ]; do
        seq=0
        for byte in "${bytes[@]:0:8}"; do
            seq=$((seq * 256 + byte))
        done
        if [ "${seq}" -eq "${want}" ]; then
            printf '%s\n' "${bytes[16]}"
            return
        fi
        offset=$((offset + 27 + 9 * bytes[18]))
    done
    return 1
}

assigned() { assignment "$1" > /dev/null 2>&1; }
paused_now() { [[ $(ps -o stat= -p "${paused}") == *T* ]]; }
exited() { ! kill -0 "$1" 2>/dev/null; }

pause_worker() {
    paused=$(process "apply $1") || fail "no apply worker $1"
    kill -STOP "${paused}"
    await 15 "apply worker $1 did not stop" paused_now
}

unpause_worker() {
    kill -CONT "${paused}"
    paused=''
}

debug_armed() { grep -q '^Breakpoint 1 at ' "${debug_log}"; }
debug_hit() { grep -Eq '^(Breakpoint 1,|Thread [0-9]+ .* hit Breakpoint 1,)' "${debug_log}"; }

arm_debugger() {
    local attach=$1 symbol=$2 action=$3
    local -a args=(-ex 'set confirm off' -ex "break ${symbol}")
    debug_log=${dir}-${action}.gdb.log
    debug_release=${dir}-${action}.release
    case "${action}" in
        kill)
            args+=(-ex "set \$finish = 0" -ex 'ignore 1 0' -x "${fixture}/attach-kill.gdb")
            ;;
        hold)
            args+=(-ex continue
                   -ex "shell for i in \$(seq 500); do [ -e '${debug_release}' ] && break; sleep 0.2; done"
                   -ex detach)
            ;;
        notify) args+=(-ex continue -ex detach) ;;
        *) fail "unknown debugger action ${action}" ;;
    esac
    timeout -k 3s 120s sudo -n gdb -q -nx -batch -p "${attach}" "${args[@]}" > "${debug_log}" 2>&1 &
    debugger=$!
    await 20 "GDB did not install the ${symbol} breakpoint" debug_armed
}

wait_debugger() {
    local rc=0
    wait "${debugger}" || rc=$?
    debugger=''
    if [ "${rc}" -ne 0 ] || ! debug_hit; then
        cat "${debug_log}"
        fail 'GDB did not reach the requested fault point'
    fi
}

resume_marker() {
    local before
    before=$(catalog "select * from pipeline_state where process_name = 'apply'")
    resume "$1"
    check 'resume of completed endpos exited' 0 "${result}"
    grep -qF 'was previously reached' "${log}" || fail 'resume ignored a matching marker'
    check 'resume kept the recorded marker' "${before}" "$(catalog "select * from pipeline_state where process_name = 'apply'")"
    settled
}

lower() {
    begin_case lower
    clone_running --endpos "${far}"
    local xmid xhigh end middle higher supervisor
    one_active_worker
    await 20 'old far cut checkpointed the first write' replay_at_active_end
    end=$(flush_lsn)
    pause_worker 0
    xmid=$(insert a 2)
    await 20 'middle transaction assignment' assigned "${xmid}"
    check 'middle transaction waits on stopped worker zero' 0 "$(assignment "${xmid}")"
    xhigh=$(insert b 3)
    await 20 'high transaction assignment' assigned "${xhigh}"
    check 'high transaction goes to the running peer' 1 "$(assignment "${xhigh}")"
    middle=$(commit_end "${xmid}")
    higher=$(commit_end "${xhigh}")
    check 'requested endpos precedes both commits' 't t' \
        "$(compare_lsn "${end}" '<' "${middle}") $(compare_lsn "${middle}" '<' "${higher}")"
    await 20 'peer committed beyond the requested lower endpos' origin_at "${slot}_w1" "${higher}"
    check 'middle target row is still absent' 0 "$(tgt -c 'select count(*) from e.a where id = 2')"

    # The cut decision only runs after the new hold generation is published.
    supervisor=$(process '') || fail 'no single-slot supervisor'
    arm_debugger "${supervisor}" follow_cut_decide notify
    set_endpos "${end}"
    wait_debugger
    unpause_worker
    wait_run 90
    check 'lowered cut left an eligible peer transaction unapplied' 1 "$(tgt -c 'select count(*) from e.a where id = 2')"
    done_at "${end}" "${higher}"
    compare_and_cleanup
}

raise() {
    begin_case raise
    clone_running
    local xid first final peer worker
    xid=$(insert a 1)
    await 20 'first transaction reached target' target_has a 1
    await 20 'first transaction is indexed' recorded "${xid}"
    first=$(commit_end "${xid}")
    peer=$(process 'apply 0') || fail 'no first worker to observe'
    worker=$(process 'apply 1') || fail 'no last worker to hold'
    arm_debugger "${worker}" pgsql_disable_pipeline_mode hold
    set_endpos "${first}"
    await 35 'last worker did not reach finish' debug_hit
    await 20 'first worker did not exit at the old endpos' exited "${peer}"
    await 20 'first worker did not reach the first confirm' origin_at "${slot}" "${first}"
    check 'last worker has not reached the first confirm' "${initial}" "$(origin "${slot}_w1")"
    check 'first run has not recorded a marker' '' "$(marker)"
    src -c 'insert into e.b values (2)'
    final=$(flush_lsn)
    check 'raised endpos is larger' t "$(compare_lsn "${first}" '<' "${final}")"
    set_endpos "${final}"
    touch "${debug_release}"
    wait_debugger
    wait_run 90
    done_at "${final}"
    compare_and_cleanup
}

sigterm() {
    begin_case sigterm
    clone_running --endpos "${far}"
    local xid end supervisor
    one_active_worker
    await 20 'old far cut checkpointed the first write' replay_at_active_end
    pause_worker 0
    xid=$(insert a 2)
    await 20 'pending transaction was assigned' assigned "${xid}"
    end=$(commit_end "${xid}")
    check 'future endpos is above the retained transaction' t "$(compare_lsn "${end}" '<' "${far}")"
    check 'pending row has not reached the target' 0 "$(tgt -c 'select count(*) from e.a where id = 2')"
    supervisor=$(process '') || fail 'no single-slot supervisor'
    kill -TERM "${supervisor}"
    wait_run 35
    unfinished
    paused=''
    check 'interrupted first worker stayed at real work' "${active_end}" "$(origin "${slot}")"
    check 'interrupted idle worker did not move' "${initial}" "$(origin "${slot}_w1")"
    resume "${end}"
    done_at "${end}"
    compare_and_cleanup
}

one_active_worker() {
    local xid=${1:-}
    [ -n "${xid}" ] || xid=$(insert a 1)
    await 20 'one worker wrote the fixture row' target_has a 1
    await 20 'active worker transaction is indexed' recorded "${xid}"
    active_end=$(commit_end "${xid}")
    await 20 'first origin for the single transaction' origin_at "${slot}" "${active_end}"
    check 'idle worker did not apply any change' "${initial}" "$(origin "${slot}_w1")"
}

idle_origin() {
    begin_case idle-origin
    clone_running
    one_active_worker
    set_endpos "${active_end}"
    wait_run 90
    if [ "$(origin "${slot}_w1")" != "${active_end}" ]; then
        if [ "${result}" -eq 0 ] ||
           grep -qF "Replication origin \"${slot}_w1\" is flushed" "${log}"; then
            fail 'idle origin did not durably reach confirm'
        fi
        fail "idle-origin run exited ${result} before the finish move"
    fi
    done_at "${active_end}"
    compare_and_cleanup
}

seed_finish_crash() {
    begin_case "$1"
    src -c 'create table e.keyless (id int)'
    clone_running
    local xid
    xid=$(src -c 'begin; select txid_current() & 4294967295; insert into e.a values (1);
                insert into e.keyless values (7), (7); commit')
    one_active_worker "${xid}"
}

check_finish_slot() {
    local start flush
    start=$(catalog 'select startpos from sentinel where id = 1')
    flush=$(catalog 'select flush_lsn from sentinel where id = 1')
    check 'inactive pgoutput slot stays inside the durable receive interval' t \
        "$(src -c "select count(*) = 1 and bool_and(plugin = 'pgoutput' and not active
                   and confirmed_flush_lsn between '${start}'::pg_lsn and '${flush}'::pg_lsn)
                   from pg_replication_slots where slot_name = '${slot}'")"
}

settled_finish_crash() {
    check_finish_slot
    check 'both keyless rows survived exactly once' 2 "$(tgt -c 'select count(*) from e.keyless where id = 7')"
    compare_and_cleanup
}

between_origins() {
    seed_finish_crash between-origins
    sql "${source_base}/postgres" -c 'create database e_finish_noise'
    sql "${source_base}/e_finish_noise" -c 'create table noise (id int)'
    local end worker supervisor
    sql "${source_base}/e_finish_noise" -c 'insert into noise values (1)'
    end=$(flush_lsn)
    check 'unpublished WAL makes both workers need the finish move' t "$(compare_lsn "${active_end}" '<' "${end}")"
    worker=$(process 'apply 1') || fail 'no last worker to hold'
    supervisor=$(process '') || fail 'no single-slot supervisor'
    arm_debugger "${worker}" pgsql_disable_pipeline_mode hold
    set_endpos "${end}"
    await 35 'last worker did not reach the finish hold' debug_hit
    await 20 'first worker did not finish' origin_at "${slot}" "${end}"
    check 'second worker is still before the finish move' "${initial}" "$(origin "${slot}_w1")"
    kill -KILL "${supervisor}"
    touch "${debug_release}"
    wait_debugger
    wait_run 35
    unfinished
    check_finish_slot
    check 'first move survives the kill' "${end}" "$(origin "${slot}")"
    check 'second move did not happen before the kill' "${initial}" "$(origin "${slot}_w1")"
    resume "${end}"
    done_at "${end}"
    resume_marker "${end}"
    settled_finish_crash
}

replay_at_active_end() { [ "$(catalog 'select replay_lsn from sentinel where id = 1')" = "${active_end}" ]; }

before_marker() {
    seed_finish_crash before-marker
    await 20 'checkpoint stored at the transaction end before setting endpos' replay_at_active_end
    local supervisor
    supervisor=$(process '') || fail 'no single-slot supervisor'
    arm_debugger "${supervisor}" sentinel_finish_checkpoint kill
    set_endpos "${active_end}"
    wait_debugger
    grep -qx 'KILLED-AT-BREAKPOINT' "${debug_log}" || fail 'GDB did not kill before the marker write'
    wait_run 35
    unfinished
    check_finish_slot
    origins_at "${active_end}"
    check 'sentinel pair looks caught up without a marker' "${active_end}|${active_end}" \
        "$(catalog 'select endpos, replay_lsn from sentinel where id = 1')"
    resume "${active_end}"
    if [ "${result}" -eq 0 ] && [ -z "$(marker)" ] &&
       grep -qF 'was previously reached' "${log}"; then
        fail 'resume accepted the sentinel pair without a done marker'
    fi
    done_at "${active_end}"
    resume_marker "${active_end}"
    settled_finish_crash
}

pgcopydb ping
cases=(lower raise sigterm idle-origin between-origins before-marker)
if [ "${CASE:-all}" != all ]; then
    cases=("${CASE}")
fi
for scenario in "${cases[@]}"; do
    case "${scenario}" in
        lower|raise|sigterm) "${scenario}" ;;
        idle-origin) idle_origin ;;
        between-origins) between_origins ;;
        before-marker) before_marker ;;
        *) fail "unknown case ${scenario}" ;;
    esac
    echo "PASS: ${scenario}"
done
