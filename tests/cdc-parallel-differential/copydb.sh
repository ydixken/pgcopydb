#! /bin/bash

# Each target starts before the writers and follows the same source history.
# Keep the one-worker cross-mode oracle free of mid-stream definition changes.

set -euo pipefail

suite=$(cd "$(dirname "$0")" && pwd)
if [[ -n ${PGCOPYDB_TEST_BINARY_DIR:-} ]]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi
scenario=${CASE:-all}
CLIENTS=${CDC_DIFFERENTIAL_CLIENTS:-16}
if [[ ${CDC_DIFFERENTIAL_FULL:-0} == 1 ]]; then default_txns=120; else default_txns=32; fi
TXNS=${CDC_DIFFERENTIAL_TXNS:-${default_txns}}
seed=${CDC_DIFFERENTIAL_SEED:-41}
[[ ${seed} =~ ^[1-9][0-9]{0,4}$ ]] || { echo 'Invalid differential seed' >&2; exit 1; }
add_column=${CDC_DIFFERENTIAL_ADD_COLUMN:-0}
case ${CDC_DIFFERENTIAL_CASES:-parallel} in
    sqlite) modes=(sqlite) ;;
    performance) modes=(performance) ;;
    cross) modes=(sqlite performance) ;;
    parallel)
        modes=(sqlite performance p2 p8)
        if [[ ${CDC_DIFFERENTIAL_FULL:-0} == 1 ]]; then modes+=(p16); fi
        ;;
    *) echo 'Invalid CDC_DIFFERENTIAL_CASES' >&2; exit 1 ;;
esac

TMPROOT=$(mktemp -d /tmp/pgcopydb-parallel-differential.XXXXXX)
SRC=${PGCOPYDB_SOURCE_PGURI}
ADMIN=${PGCOPYDB_TARGET_PGURI}
TGT_BASE=${PGCOPYDB_TARGET_PGURI%/*}
FILTERS=${suite}/filters.ini
snapshot_pid='' follow_pid=''
client_pids=()
holder=()

cleanup() {
    local status=$? pid
    trap - EXIT
    test -z "${follow_pid}" || kill -KILL -- "-${follow_pid}" 2>/dev/null || true
    test -z "${snapshot_pid}" || kill -TERM "${snapshot_pid}" 2>/dev/null || true
    for pid in ${holder[@]+"${holder[@]}"}; do
        [[ -z $pid ]] || kill -TERM "$pid" 2>/dev/null || true
    done
    for pid in ${client_pids[@]+"${client_pids[@]}"}; do
        kill -TERM "${pid}" 2>/dev/null || true
    done
    if test "${status}" -ne 0; then
        for log in "${TMPROOT}"/*.log "${TMPROOT}"/*/*.log; do
            test ! -f "${log}" || { echo "==> ${log}"; tail -n 40 "${log}"; }
        done
    fi
    exit "${status}"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
q() { timeout 300s psql -AtqX -v ON_ERROR_STOP=1 -d "$1" -c "$2"; }
src_sql() { q "${SRC}" "$1"; }
tgt_uri() { echo "${TGT_BASE}/diff_$1"; }
sums() { timeout 300s psql -AtqX -v ON_ERROR_STOP=1 -d "$1" -f "${suite}/sums.sql"; }
segs() { find "$1" -name '*.seg' -print -quit; }

workers() {
    case $1 in sqlite | performance) echo 1 ;; p*) echo "${1#p}" ;; esac
}
case_env() {
    local mode=performance
    if [[ $1 == sqlite ]]; then mode=sqlite; fi
    printf '%s\n' "PGCOPYDB_TARGET_PGURI=$(tgt_uri "$1")" \
        "TMPDIR=${TMPROOT}/$1" "XDG_DATA_HOME=${TMPROOT}/$1/cdc" \
        "PGCOPYDB_FOLLOW_MODE=${mode}" "PGCOPYDB_WAL_WORKERS=$(workers "$1")"
}

generate_clients() {
    local db=$1 logs=$2 c lines
    for c in $(seq 1 "${CLIENTS}"); do
        psql -AtqX -v ON_ERROR_STOP=1 -d "${db}" -v "client=${c}" -v "txns=${TXNS}" -v "seed=${seed}" \
            -o "${logs}/client-${c}.sql" -f "${suite}/generate.sql" \
            > "${logs}/generate-${c}.log" 2>&1 ||
            fail "client ${c}: the generator failed: $(cat "${logs}/generate-${c}.log")"
        lines=$(grep -c '^begin; ' "${logs}/client-${c}.sql" || true)
        test "${lines}" = "${TXNS}" ||
            fail "client ${c}: the generator wrote ${lines} transactions, expected ${TXNS}"
    done
    echo "generated ${CLIENTS} client scripts of ${TXNS} transactions each"
}

start_clients() {
    local db=$1 logs=$2 c
    for c in $(seq 1 "${CLIENTS}"); do
        psql -AtqX -v ON_ERROR_STOP=1 -d "${db}" -f "${logs}/client-${c}.sql" \
            > "${logs}/client-${c}.log" 2>&1 &
        client_pids+=($!)
    done
}

finish_clients() {
    local db=$1 pid missing
    for pid in "${client_pids[@]}"; do wait "${pid}" || fail "seed ${seed}: a workload client failed"; done
    client_pids=()

    committed=$(q "${db}" 'select count(*) from d_oplog')
    test "${committed}" = "$(( CLIENTS * TXNS ))" ||
        fail "the source holds ${committed} workload transactions, expected $(( CLIENTS * TXNS ))"
    missing=$(q "${db}" "select coalesce(string_agg(c, ',' order by c), '') from
        (values ('keyed-upsert'), ('keyed-update'), ('keyed-keychange'), ('keyed-del-ins'),
                ('full-key-update'), ('nokey-dup-insert'), ('nokey-update'), ('nokey-delete'),
                ('deferrable'), ('using-index'), ('ts-key'), ('secondary'), ('partition-move'),
                ('toast'), ('hot'), ('multi-table'), ('large'), ('truncate'), ('altered')) v(c)
        where not exists (select 1 from d_oplog o where o.cls = v.c)")
    test -z "${missing}" || fail "the workload never reached these classes: ${missing}"
    echo "workload committed ${committed} transactions over every class of the mix"

    psql -Xq -v ON_ERROR_STOP=1 -d "${db}" -v "seed=${seed}" -f "${suite}/handover.sql"
}

# compare data hashes printed values. Invariant 21 admits a scale difference only
# for coexisting keyless values that compare equal; sums.sql checks their grouped contents.
verify_compare() {
    local source=$1 target=$2 output=$3 sums_file=$4 rc=0 pair=match
    shift 4
    timeout 120s "$@" > "${output}/compare.json" 2> "${output}/compare.log" || rc=$?
    [[ $rc == 12 ]] || fail "compare data expected only intentional differences, exit ${rc}"
    local raw='select array_agg(t::text order by t::text) from d_scale_pair t'
    if [[ $(q "${source}" "${raw}") != "$(q "${target}" "${raw}")" ]]; then pair=differ; fi
    {
        awk -v pair="${pair}" '{print $1, ($1 == "public.d_scale_pair" ? pair : "match")}' "$sums_file"
        echo 'public.d_excluded differ'
    } | LC_ALL=C sort > "${output}/expected.txt"
    sqlite3 -init /dev/null -batch -noheader -list :memory: "select json_extract(value, '$.schema') || '.' || json_extract(value, '$.name') || ' ' ||
        json_extract(value, '$.status') from json_each(cast(readfile('${output}/compare.json') as text)) order by 1" \
        > "${output}/compared.txt"
    diff -u "${output}/expected.txt" "${output}/compared.txt" || fail 'compare data disagrees with the per-table oracle'
}

pgcopydb ping
if [[ ${scenario} != all && ${scenario} != real ]]; then
    # shellcheck source=controls.sh
    source "${suite}/controls.sh"
    run_control "${scenario}"
    exit
fi
psql -AtqX -v ON_ERROR_STOP=1 -d "${SRC}" -f "${suite}/schema.sql" \
    > "${TMPROOT}/schema.log" 2>&1 || fail "the source schema failed: $(cat "${TMPROOT}/schema.log")"

generate_clients "${SRC}" "${TMPROOT}"

# Both cases take their consistent point before the workload starts, so they
# see the same source history from their own slot.
for mode in "${modes[@]}"; do
    dir=${TMPROOT}/${mode}
    mkdir -p "${dir}"
    mapfile -t e < <(case_env "${mode}")
    q "${ADMIN}" "drop database if exists diff_${mode}"
    q "${ADMIN}" "create database diff_${mode}"
    if [[ $(workers "${mode}") -gt 1 ]]; then
        ready=$(src_sql 'select pg_current_wal_flush_lsn()')
        timeout 90 env "${e[@]}" pgcopydb clone --follow --filters "${FILTERS}" \
            --slot-name "s_${mode}" --origin "s_${mode}" --endpos "${ready}" \
            > "${dir}/clone.log" 2>&1 || fail "${mode}: parallel clone failed"
        test "$(q "$(tgt_uri "${mode}")" 'select count(*) from d_excluded')" = 0 ||
            fail "${mode}: clone included old excluded rows"
        continue
    fi
    env "${e[@]}" pgcopydb snapshot --follow --slot-name "s_${mode}" \
        > "${dir}/snapshot.out" 2> "${dir}/snapshot.log" &
    snapshot_pid=$!
    timeout 120s bash -c "until test -s '${dir}/snapshot.out'; do sleep 0.2; done" ||
        fail "${mode}: snapshot exported nothing within 120 s"
    env "${e[@]}" pgcopydb stream setup --origin "s_${mode}" --slot-name "s_${mode}" \
        > "${dir}/setup.log" 2>&1 || fail "${mode}: stream setup failed"
    env "${e[@]}" pgcopydb clone --filters "${FILTERS}" \
        > "${dir}/clone.log" 2>&1 || fail "${mode}: clone failed"
    kill -TERM "${snapshot_pid}"
    wait "${snapshot_pid}" || true
    snapshot_pid=
    env "${e[@]}" pgcopydb stream sentinel set apply \
        > "${dir}/sentinel.log" 2>&1 || fail "${mode}: stream sentinel set apply failed"
    test "$(q "$(tgt_uri "${mode}")" 'select count(*) from d_excluded')" = 0 ||
        fail "${mode}: the clone copied d_excluded, which the filters exclude from the data"
    echo "${mode}: cloned into diff_${mode} on slot s_${mode}, d_excluded left empty"
done
test "$(src_sql 'select count(*) from d_excluded')" = 50 ||
    fail "the source lost d_excluded rows, so the filter check above is vacuous"

start_clients "${SRC}" "${TMPROOT}"

if test "${add_column}" = 1; then
    # mid-stream, so apply meets a RELATION message whose column list grew
    half=$(( CLIENTS * TXNS / 2 ))
    deadline=$((SECONDS + 600))
    until test "$(src_sql 'select count(*) from d_oplog')" -ge "${half}"; do
        test "${SECONDS}" -lt "${deadline}" || fail "the workload did not reach ${half} transactions in 600 s"
        sleep 0.5
    done
    for mode in "${modes[@]}"; do
        q "$(tgt_uri "${mode}")" 'alter table d_altered add column extra int'
    done
    src_sql 'alter table d_altered add column extra int'
    src_sql "insert into d_altered (id, v, extra) values (nextval('d_seq'), 0, 42)"
    echo "added d_altered.extra on the source and on every target, mid-workload"
fi

finish_clients "${SRC}"
endpos=$(src_sql 'select pg_current_wal_flush_lsn()')
echo "endpos ${endpos}, set after the last client committed"

for mode in "${modes[@]}"; do
    dir=${TMPROOT}/${mode}
    mapfile -t e < <(case_env "${mode}")
    env "${e[@]}" pgcopydb stream sentinel set endpos "${endpos}" \
        > "${dir}/endpos.log" 2>&1 || fail "${mode}: stream sentinel set endpos failed"
    setsid env "${e[@]}" pgcopydb follow --resume --not-consistent --slot-name "s_${mode}" --origin "s_${mode}" --notice > "${dir}/follow.log" 2>&1 &
    follow_pid=$!
    deadline=$((SECONDS + 600))
    while kill -0 "${follow_pid}" 2>/dev/null; do
        test "${SECONDS}" -lt "${deadline}" || fail "${mode}: follow did not exit at endpos within 600 s"
        sleep 0.5
    done
    rc=0
    wait "${follow_pid}" || rc=$?
    follow_pid=
    test "${rc}" = 0 || fail "${mode}: follow exited ${rc}"

    if test "${mode}" = sqlite; then
        test -z "$(segs "${dir}")" ||
            fail "sqlite: the work directory holds $(segs "${dir}"), so the run took the raw path"
    else
        test -n "$(segs "${dir}")" ||
            fail "performance: the work directory holds no .seg file, so the run took the SQLite path"
    fi

    n=$(workers "${mode}")
    if (( n > 1 )); then
        grep -Fq "Follow mode is now done, ${n} WAL workers reached endpos" "${dir}/follow.log" ||
            fail "${mode}: the requested parallel supervisor did not finish"
        origins=$(q "$(tgt_uri "${mode}")" "select array(select roname::text from pg_replication_origin
            where roname='s_${mode}' or starts_with(roname, 's_${mode}_w') order by 1) =
            array(select case when i=0 then 's_${mode}' else 's_${mode}_w' || i end
                  from generate_series(0,${n}-1) i order by 1)")
        [[ ${origins} == t ]] || fail "${mode}: the target origin set differs from ${n} workers"
    fi

    sums "${SRC}" > "${TMPROOT}/sums-source-${mode}.txt"
    sums "$(tgt_uri "${mode}")" > "${TMPROOT}/sums-${mode}.txt"
    diff -u "${TMPROOT}/sums-source-${mode}.txt" "${TMPROOT}/sums-${mode}.txt" ||
        fail "${mode}: the target differs from the source, see the table names above"
    test -s "${TMPROOT}/sums-${mode}.txt" || fail "${mode}: the row hash list is empty"
    verify_compare "${SRC}" "$(tgt_uri "${mode}")" "${dir}" "${TMPROOT}/sums-source-${mode}.txt" \
        env "${e[@]}" pgcopydb compare data --json

done

if [[ -s ${TMPROOT}/sums-performance.txt ]]; then
    for mode in "${modes[@]}"; do
        diff -u "${TMPROOT}/sums-performance.txt" "${TMPROOT}/sums-${mode}.txt" ||
            fail "seed ${seed}: ${mode} and performance N=1 left different target data"
    done
fi

for mode in "${modes[@]}"; do
    mapfile -t e < <(case_env "${mode}")
    env "${e[@]}" pgcopydb stream cleanup --origin "s_${mode}" --slot-name "s_${mode}" \
        > "${TMPROOT}/${mode}/cleanup.log" 2>&1 || fail "${mode}: stream cleanup failed"
done

echo "PASS: seed ${seed}, ${committed} generated transactions, modes ${modes[*]}"
if [[ ${scenario} == all ]]; then
    # shellcheck source=controls.sh
    source "${suite}/controls.sh"
    for control in dependencies progress recovery; do run_control "${control}"; done
fi
