#!/bin/bash

set -euo pipefail

if [ -n "${PGCOPYDB_TEST_BINARY_DIR:-}" ]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

root=$(mktemp -d /tmp/pgcopydb-barrier.XXXXXX)
source_base=${PGCOPYDB_SOURCE_PGURI%/*}
target_base=${PGCOPYDB_TARGET_PGURI%/*}
pid='' holder='' dir='' log=''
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
    if [ -n "${holder}" ]; then
        release || true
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
    local db=b_${1//-/_}
    dir=${root}/$1
    slot=barrier_${1//-/_}
    group_ms=200
    barrier_rows=100000
    export PGCOPYDB_SOURCE_PGURI=${source_base}/${db}
    export PGCOPYDB_TARGET_PGURI=${target_base}/${db}
    sql "${source_base}/postgres" -c "create database ${db}"
    sql "${target_base}/postgres" -c "create database ${db}"
    src -c 'create schema b'
    printf '\n=== %s\n' "$1"
}

start() {
    local label=$1
    shift
    log=${dir}-${label}.log
    PGCOPYDB_APPLY_GROUP_MS=${group_ms} PGCOPYDB_APPLY_BARRIER_ROWS=${barrier_rows} \
        pgcopydb "$@" --wal-workers 2 --slot-name "${slot}" --origin "${slot}" \
        --dir "${dir}" --verbose > "${log}" 2>&1 &
    pid=$!
}

dispatch_ready() {
    pgrep -f '^pgcopydb: follow dispatch( |$)' > /dev/null
}

clone_running() {
    start clone clone --follow
    await 60 'dispatcher after clone' dispatch_ready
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
    [ "$(src -c "select count(*) from pg_replication_slots where slot_name = '${slot}' and active")" -eq 0 ]
}

settled() {
    await 15 'pgcopydb processes were not reaped' empty_process_list
    await 20 'the source slot was not released' inactive_slot
}

stop_run() {
    local supervisor
    supervisor=$(pgrep -P "${pid}" -f '^pgcopydb: follow *$' || true)
    kill -TERM "${supervisor:-${pid}}"
    wait_run 20
    if [ "${result}" -eq 0 ] || [ "${result}" -eq 124 ]; then
        fail "interrupted follow exited ${result}"
    fi
    settled
}

finish_run() {
    pgcopydb stream sentinel set endpos --current --dir "${dir}" > "${dir}-endpos.log" 2>&1 ||
        fail 'could not set endpos'
    wait_run 90
    check 'follow reached endpos' 0 "${result}"
    grep -qF 'Follow mode is now done, 2 WAL workers reached endpos' "${log}" ||
        fail 'the supervisor did not report both workers done'
    settled
}

compare_data() {
    pgcopydb compare data --dir "${dir}-compare" > "${dir}-compare.log" 2>&1 ||
        { cat "${dir}-compare.log"; fail 'source and target data differed'; }
}

cleanup() {
    pgcopydb stream cleanup --slot-name "${slot}" --origin "${slot}" --dir "${dir}" \
        > "${dir}-cleanup.log" 2>&1 ||
        { cat "${dir}-cleanup.log"; fail 'stream cleanup failed'; }
}

# The blocker belongs to this case database and holds a transaction open.
holder_ready() {
    [ "$(tgt -c "select count(*) from pg_stat_activity where datname = current_database() and application_name = 'barrier_holder' and query = 'select pg_sleep(90)'")" -eq 1 ]
}

hold() {
    PGAPPNAME=barrier_holder timeout 95s psql -X -Atq -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" \
        -c begin -c "$1" -c 'select pg_sleep(90)' > "${dir}-holder.log" 2>&1 &
    holder=$!
    await 15 'the target blocker did not acquire its lock' holder_ready
}

release() {
    tgt -c "select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and application_name = 'barrier_holder'" > /dev/null
    wait "${holder}" 2>/dev/null || true
    holder=''
}

relation_waiters() {
    tgt -c "select count(distinct pid) from pg_locks where not granted and relation = '$1'::regclass"
}

tally_waiters() {
    tgt -c "select count(distinct a.pid) from pg_stat_activity a join pg_locks l using (pid)
             where a.wait_event_type = 'Lock' and l.relation = 'b_probe.tally'::regclass
               and l.mode = 'RowExclusiveLock'"
}

waiters() { [ "$("$1" "${3:-}")" = "$2" ]; }

transaction() {
    src -c "begin; select txid_current() & 4294967295; $1; commit"
}

spool_record() {
    pgcopydb list spool --json --dir "${dir}" |
        jq -er --argjson xid "$1" '.[] | select(.xid == $xid) | [.segment, .seq, .end_lsn] | @tsv'
}

recorded() { spool_record "$1" > /dev/null 2>&1; }

# The 19-byte assignment prefix carries the sequence, worker, barrier and wait count.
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
            printf '%s %s\n' "${bytes[16]}" "${bytes[17]}"
            return
        fi
        offset=$((offset + 27 + 9 * bytes[18]))
    done
    return 1
}

assigned() { assignment "$1" > /dev/null 2>&1; }

checkpointed() {
    local row wal replay
    row=$(spool_record "$1") || return 1
    wal=${row##*$'\t'}
    replay=$(pgcopydb stream sentinel get --replay-lsn --dir "${dir}") || return 1
    [ "$(src -c "select '${replay}'::pg_lsn >= '${wal}'")" = t ]
}

keyed_tables() {
    src -c 'create table b.items (id int primary key, value text not null)' \
        -c 'create table b.plain (id int primary key)'
}

partitioned_table() {
    src -c 'create table b.items (id int primary key, value text not null) partition by range (id)' \
        -c 'create table b.items_lo partition of b.items for values from (0) to (100)' \
        -c 'create table b.plain (id int primary key)'
}

publish_root() {
    src -c "alter publication ${slot} set (publish_via_partition_root = true)"
}

order_pair() {
    local label=$1 before_sql=$2 after_sql=$3 before after placement
    hold 'lock table b.items in access exclusive mode'
    before=$(transaction "${before_sql}")
    await 15 "${label} assignment" assigned "${before}"
    placement=$(assignment "${before}")
    check "${label} is a barrier" 1 "${placement#* }"
    await 15 "${label} worker blocked at target" waiters relation_waiters 1 b.items
    after=$(transaction "${after_sql}")
    await 15 "${label} later change was received" recorded "${after}"
    if assigned "${after}"; then
        fail "${label} later assignment crossed the blocked barrier"
    fi
    release
    await 20 "${label} later change committed" checkpointed "${after}"
}

ordering() {
    begin_case ordering
    keyed_tables
    src -c "insert into b.items values (1, 'seed')"
    barrier_rows=4
    clone_running
    local initial
    initial=$(transaction "update b.items set value = 'before' where id = 1")
    await 20 'old definition checkpointed' checkpointed "${initial}"
    order_pair truncate 'truncate b.items' "insert into b.items values (1, 'after truncate')"
    src -c 'alter table b.items replica identity full'
    order_pair definition "update b.items set value = 'new identity' where id = 1" \
        "insert into b.items values (2, 'after definition')"
    order_pair oversized "insert into b.items select i, 'batch' from generate_series(3, 8) i" \
        "update b.items set value = 'after batch' where id = 5"
    finish_run
    check 'same-table changes survived all barriers' '2' \
          "$(tgt -c "select count(*) from b.items where value in ('after definition', 'after batch')")"
    compare_data
    cleanup
}

toast() {
    begin_case toast
    src -c 'create table b.items (id int not null, value int not null, payload text not null)' \
        -c 'alter table b.items alter payload set storage external' \
        -c 'alter table b.items replica identity full' \
        -c "insert into b.items select seed, 0, string_agg(md5((seed * 10000 + i)::text), '') from generate_series(1, 2) seed cross join generate_series(1, 300) i group by seed"
    clone_running
    local changed placement
    check 'FULL fixture uses external TOAST storage' t \
        "$(src -c "select pg_relation_size(reltoastrelid) > 0 from pg_class where oid = 'b.items'::regclass")"
    changed=$(transaction 'update b.items set value = 1 where id = 1')
    await 15 'TOAST update assignment' assigned "${changed}"
    placement=$(assignment "${changed}")
    check 'unchanged toasted FULL value stayed parallel' 0 "${placement#* }"
    finish_run
    check 'TOAST update reached the target' 1 "$(tgt -c 'select value from b.items where id = 1')"
    compare_data
    cleanup
}

install_tally() {
    tgt <<'SQL'
create schema b_probe;
create table b_probe.tally (id int primary key, total int not null);
insert into b_probe.tally values (1, 0);
create function b_probe.add_item() returns trigger language plpgsql as $$
declare previous int;
begin
    select total into previous from b_probe.tally where id = 1;
    update b_probe.tally set total = previous + 1 where id = 1;
    return new;
end;
$$;
SQL
}

install_trigger() {
    tgt -c "create trigger count_item after insert on $1 for each row execute function b_probe.add_item()" \
        -c "alter table $1 enable always trigger count_item"
}

no_plain_notice() {
    grep -qF 'Target relation "b"."plain" is keyed' "${log}" ||
        fail 'the untouched table was never classified'
    if grep -qF 'Barrier table "b"."plain"' "${log}"; then
        fail 'an ordinary table was reported as a barrier'
    fi
}

notice() { grep -qF 'Barrier table "b"."items": replica-enabled trigger' "${log}"; }

trigger_total() {
    local name=$1 target=b.items x1 x2 placed1 placed2
    begin_case "${name}"
    if [ "${name}" = partition-trigger-total ]; then
        partitioned_table
        target=b.items_lo
    else
        keyed_tables
    fi
    clone_running
    if [ "${target}" = b.items_lo ]; then
        publish_root
    fi
    install_tally
    install_trigger "${target}"

    # Both sessions read the old total before updating the locked tally row.
    hold 'select id from b_probe.tally where id = 1 for update'
    x1=$(transaction "insert into b.items values (1, 'first')")
    await 15 'first trigger waiting on its target tally' waiters tally_waiters 1
    x2=$(transaction "insert into b.items values (2, 'second')")
    await 15 'second trigger assignment' assigned "${x2}"
    placed1=$(assignment "${x1}")
    placed2=$(assignment "${x2}")
    if [ "${placed1%% *}" != "${placed2%% *}" ]; then
        await 15 'both independently assigned triggers read the same old total' waiters tally_waiters 2
    fi
    release
    src -c 'insert into b.plain values (1)'
    finish_run
    check "${name} differs" 2 "$(tgt -c 'select total from b_probe.tally')"
    notice || fail 'trigger barrier notice missing'
    no_plain_notice
    check "${name} first assignment is a barrier" 1 "${placed1#* }"
    check "${name} second assignment is a barrier" 1 "${placed2#* }"
    compare_data
    cleanup
}

notice_control() {
    begin_case notice-control
    keyed_tables
    clone_running
    install_tally
    install_trigger b.items
    tgt -c 'drop trigger count_item on b.items'
    src -c "insert into b.items values (1, 'no trigger')"
    finish_run
    grep -qF 'Target relation "b"."items" is keyed' "${log}" ||
        fail 'the dropped-trigger control never classified its table'
    if notice; then
        fail 'dropped trigger still produced a barrier notice'
    fi
    echo 'caught: dropped-trigger omitted the required barrier notice'
    compare_data
    cleanup
}

last_checkpoint() {
    local xid
    xid=$(transaction "insert into b.items values (1, 'at W')")
    await 20 'initial relation and checkpoint' checkpointed "${xid}"
}

queue_unapplied() {
    local x1 x2 w1 w2
    hold 'lock table b.items in access exclusive mode'
    x1=$(transaction "insert into b.items values (2, 'pending one')")
    await 15 'first unapplied assignment' assigned "${x1}"
    await 15 'first worker blocked before DML' waiters relation_waiters 1 b.items
    x2=$(transaction "insert into b.items values (3, 'pending two')")
    await 15 'second unapplied assignment' assigned "${x2}"
    w1=$(assignment "${x1}")
    w2=$(assignment "${x2}")
    [ "${w1%% *}" != "${w2%% *}" ] || fail 'the two pending assignments used the same worker'
    await 15 'both independent workers were blocked before DML' waiters relation_waiters 2 b.items
    stop_run
    release
    check 'retained assignments have not run SQL' 0 "$(tgt -c 'select count(*) from b.items where id > 1')"
    if ! assigned "${x1}" || ! assigned "${x2}"; then
        fail 'pending assignments were not durable'
    fi
}

resume_to_end() {
    local endpos
    endpos=$(src -c 'select pg_current_wal_flush_lsn()')
    start resume follow --resume --not-consistent --endpos "${endpos}"
    wait_run 90
}

resumed_equal() {
    check 'resume reached endpos' 0 "${result}"
    grep -qF 'Follow mode is now done, 2 WAL workers reached endpos' "${log}" ||
        fail 'resume did not report both workers done'
    settled
    compare_data
    cleanup
}

check_facts_refusal() {
    check 'resume refused target facts before entering apply' 3 "${result}"
    grep -qF 'Refusing to resume: target facts changed for "b"."items"' "${log}" ||
        fail 'resume did not report the changed target facts'
    settled
    check 'refused resume did not send pending statements' 0 "$(tgt -c 'select count(*) from b.items where id > 1')"
}

trigger_drift() {
    begin_case trigger-drift
    keyed_tables
    clone_running
    install_tally
    last_checkpoint
    queue_unapplied
    install_trigger b.items

    hold 'select id from b_probe.tally where id = 1 for update'
    start drift follow --resume --not-consistent
    local deadline=$((SECONDS + 20))
    while kill -0 "${pid}" 2>/dev/null; do
        if waiters tally_waiters 2; then
            release
            finish_run
            check 'stored facts ignored changed the running total' 2 "$(tgt -c 'select total from b_probe.tally')"
            fail 'the changed trigger was not refused'
        fi
        [ "${SECONDS}" -lt "${deadline}" ] || fail 'changed trigger neither refused nor ran concurrent SQL'
        sleep 0.1
    done
    wait_run 1
    release
    check_facts_refusal
    check 'refused trigger has no side effect' 0 "$(tgt -c 'select total from b_probe.tally')"
    tgt -c 'alter table b.items disable trigger count_item'
    resume_to_end
    resumed_equal
}

index_drift() {
    begin_case index-drift
    keyed_tables
    clone_running
    last_checkpoint
    queue_unapplied
    tgt -c 'create unique index new_constraint on b.items (value)'
    start drift follow --resume --not-consistent
    wait_run 20
    check_facts_refusal
    tgt -c 'drop index b.new_constraint'
    resume_to_end
    resumed_equal
}

partition_resume() {
    begin_case partition-resume
    partitioned_table
    clone_running
    publish_root
    last_checkpoint
    queue_unapplied
    local equivalent='create table b.items_hi partition of b.items for values from (100) to (200)'
    src -c "${equivalent}"
    tgt -c "${equivalent}"
    src -c "insert into b.items values (101, 'new partition')"
    resume_to_end
    check 'new partition received its row' 1 "$(tgt -c 'select count(*) from b.items_hi')"
    resumed_equal
}

identity_resume() {
    begin_case identity-resume
    keyed_tables
    clone_running
    last_checkpoint
    hold 'lock table b.items in access exclusive mode'
    src -c 'alter table b.items replica identity full'
    local changed placement oid facts
    changed=$(transaction "update b.items set value = 'new identity above W' where id = 1")
    await 15 'new definition assignment' assigned "${changed}"
    placement=$(assignment "${changed}")
    check 'new definition above W is a barrier' 1 "${placement#* }"
    await 15 'new definition worker was blocked before DML' waiters relation_waiters 1 b.items
    oid=$(src -c "select 'b.items'::regclass::oid")
    facts=$(sqlite3 -readonly -init /dev/null -batch -noheader "${dir}/schema/source.db" \
        "select group_concat(fact || ':' || (record_offset > 0), ',') from (select fact, record_offset from cdc_target_fact_revision where oid = ${oid} order by record_offset)")
    check 'both wire definitions were recorded for the same table' 'keyed:0,serial:1' "${facts}"
    if checkpointed "${changed}"; then
        fail 'new wire definition did not remain above W'
    fi
    stop_run
    release
    check 'new definition has not run SQL' 'at W' "$(tgt -c 'select value from b.items where id = 1')"
    resume_to_end
    if [ "${result}" -eq 3 ] &&
       grep -qF 'Refusing to resume: target facts changed for "b"."items" (stored serial, now keyed)' "${log}"; then
        fail 'resume classified new facts under the stale RELATION at W'
    fi
    resumed_equal
}

alternating_done() {
    [ "$(tgt -c 'select count(*) from b.plain' -c 'select total from b_probe.tally')" = $'3\n3' ]
}

alternating() {
    begin_case alternating
    keyed_tables
    group_ms=30000
    clone_running
    install_tally
    install_trigger b.items
    local first last placement
    first=$(transaction "insert into b.items values (1, 'barrier one')")
    src -c 'insert into b.plain values (1)' \
        -c "insert into b.items values (2, 'barrier two')" \
        -c 'insert into b.plain values (2)' \
        -c "insert into b.items values (3, 'barrier three')"
    last=$(transaction 'insert into b.plain values (3)')
    await 12 'first alternating barrier assignment' assigned "${first}"
    placement=$(assignment "${first}")
    check 'alternating workload starts with a barrier' 1 "${placement#* }"
    await 12 'last alternating transaction was received' recorded "${last}"
    await 8 'alternating barriers missed the idle commit deadline' alternating_done
    finish_run
    notice || fail 'trigger barrier notice missing'
    no_plain_notice
    compare_data
    cleanup
}

pgcopydb ping

cases=(ordering toast trigger-total partition-trigger-total notice-control
       trigger-drift index-drift partition-resume identity-resume alternating)
if [ "${CASE:-all}" != all ]; then
    cases=("${CASE}")
fi
for scenario in "${cases[@]}"; do
    case "${scenario}" in
        ordering|toast) "${scenario}" ;;
        trigger-total|partition-trigger-total) trigger_total "${scenario}" ;;
        notice-control) notice_control ;;
        trigger-drift) trigger_drift ;;
        index-drift) index_drift ;;
        partition-resume) partition_resume ;;
        identity-resume) identity_resume ;;
        alternating) alternating ;;
        *) fail "unknown case ${scenario}" ;;
    esac
    echo "PASS: ${scenario}"
done
