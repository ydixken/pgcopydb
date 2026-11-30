#! /bin/bash

set -euo pipefail

if [[ -n ${PGCOPYDB_TEST_BINARY_DIR:-} ]]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

# One receiver and three workers share a cut. Clean completion moves every
# origin through the safe confirm position. Incomplete work must stay resumable.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}
WAL=${SRC%/*}/ep_wal
S=pgcopydb

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }

# pgrep exits 1 when nothing matches, and 2 or more when it failed to look
no_pgcopydb() {
    local rc=0
    pgrep -a -x pgcopydb || rc=$?
    if [ "${rc}" -ne 1 ]; then
        echo "FAIL: pgcopydb processes are left after $1, pgrep exit ${rc}" >&2
        exit 1
    fi
}

# settled what: no pgcopydb process is left within 15 s
settled() {
    for _ in $(seq 30); do
        pgrep -x pgcopydb > /dev/null || break
        sleep 0.5
    done
    no_pgcopydb "$1"
}

# fail message: stop the run and show its log
fail() {
    kill "${pid}" 2> /dev/null || true
    pkill -f '^pgcopydb: ' 2> /dev/null || true
    cat "${log}"
    echo "FAIL ${label}: $1" >&2
    exit 1
}

# A walsender can still hold the slot after its receiver exits.
wait_slots_inactive() {
    for _ in $(seq 60); do
        [ "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots where active')" -eq 0 ] && return
        sleep 0.5
    done
    echo "FAIL: replication slots still active" >&2
    exit 1
}

flush_lsn() { sql "${SRC}" -c 'select pg_current_wal_flush_lsn()'; }

# commit_record lsn xid: start and end of the COMMIT record of xid, after lsn
commit_record() {
    sql "${WAL}" -F ' ' -c "select start_lsn, end_lsn from pg_get_wal_records_info('$1', pg_current_wal_flush_lsn()) where record_type = 'COMMIT' and xid::text = '$2'"
}

# lsn_cmp a op b: t or f, compared as pg_lsn
lsn_cmp() { sql "${SRC}" -c "select '$1'::pg_lsn $2 '$3'::pg_lsn"; }

# origins: name=t|f per worker origin, t when it is at the given LSN
origins_at() {
    sql "${TGT}" -c "select string_agg(roname || '=' || (pg_replication_origin_progress(roname, true) = '$1')::text::char, ' ' order by roname collate \"C\") from pg_replication_origin"
}

rows() {
    local t out=''
    for t in ep.a ep.b; do
        out="${out} $(sql "$1" -c "select count(*) from ${t} where id = $2")"
    done
    echo "${out# }"
}

# wait_log count pattern: the log matches pattern count times within 60 s
wait_log() {
    for _ in $(seq 120); do
        [ "$(grep -cE "$2" "${log}" || true)" -ge "$1" ] && return
        kill -0 "${pid}" 2> /dev/null || break
        sleep 0.5
    done
    fail "the log does not match ${1} times: $2"
}

# finish secs: rc is the exit status of the run, 124 while it still runs
finish() {
    rc=124
    for _ in $(seq $(($1 * 2))); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            return
        fi
        sleep 0.5
    done
}

canary() {
    check "${label} rows of ep.k" "$(sql "${SRC}" -c 'select count(*) from ep.k')" \
          "$(sql "${TGT}" -c 'select count(*) from ep.k')"
}

origins() {
    sql "${TGT}" -c "select string_agg(roname || '=' || pg_replication_origin_progress(roname, true), ' ' order by roname collate \"C\") from pg_replication_origin"
}

all_at() {
    check 'origins at the safe confirm position' "${S}=t ${S}_w1=t ${S}_w2=t" "$(origins_at "$1")"
}

process() {
    pgrep -f "^pgcopydb: follow${1:+ $1} *\$"
}

pause_process() {
    kill -STOP "$1"
    for _ in $(seq 60); do
        [[ $(ps -o stat= -p "$1") == T* ]] && return
        sleep 0.1
    done
    fail "process $1 did not stop"
}

start() {
    label=$1
    worker_count=${2:-3}
    dir=/tmp/$1
    log=${dir}.log
    sql "${TGT}" -c 'drop schema if exists ep cascade' > /dev/null
    pgcopydb clone --follow --verbose --dir "${dir}" --wal-workers "${worker_count}" > "${log}" 2>&1 &
    pid=$!
    wait_log 1 'Started single-slot dispatch process'
    check 'source slot and publication' "${S} ${S}" \
          "$(sql "${SRC}" -c 'select slot_name from pg_replication_slots') $(sql "${SRC}" -c 'select pubname from pg_publication')"
    local expected="${S} ${S}_w1"
    (( worker_count != 3 )) || expected+=" ${S}_w2"
    check 'target origins' "${expected}" \
          "$(sql "${TGT}" -c 'select string_agg(roname, chr(32) order by roname collate "C") from pg_replication_origin')"
}

resume() {
    log=/tmp/${label}-resume.log
    pgcopydb follow --resume --not-consistent --verbose --dir "${dir}" --wal-workers "${worker_count}" > "${log}" 2>&1 &
    pid=$!
}

set_endpos() {
    pgcopydb stream sentinel set endpos --dir "${dir}" "$1" > /dev/null
}

done_at() {
    finish 120
    [ "${rc}" -eq 0 ] || fail "follow exited ${rc}"
    grep -qF "Follow mode is now done, ${worker_count} WAL workers reached endpos $1," "${log}" ||
        fail "follow did not finish at $1"
}

unfinished() {
    finish 60
    [ "${rc}" -ne 0 ] && [ "${rc}" -ne 124 ] || fail "unfinished run exited ${rc}"
    settled "${label}"
    wait_slots_inactive
    if grep -qF 'Follow mode is now done' "${log}"; then
        fail 'unfinished run reported completion'
    fi
}

wait_applied() {
    for _ in $(seq 120); do
        [ "$(rows "${TGT}" "$1")" = '1 1' ] && return
        kill -0 "${pid}" 2> /dev/null || break
        sleep 0.5
    done
    fail "target did not apply both rows with id $1"
}

wait_walsender() {
    for _ in $(seq 120); do
        [ "$(sql "${SRC}" -c "select count(*) from pg_stat_replication where write_lsn >= '$1'")" = 1 ] && return
        sleep 0.5
    done
    fail "walsender did not report write progress through $1"
}

# Pause the last worker at its terminal operation while peers can finish.
hold_finish() {
    held=/tmp/${label}.held
    go=/tmp/${label}.go
    apply=$(process 'apply 2') || fail 'no apply worker 2'
    timeout 120s sudo -n gdb -q -nx -batch -p "${apply}" \
        -ex 'set confirm off' -ex 'break pgsql_disable_pipeline_mode' -ex continue \
        -ex "shell touch '${held}'; for i in \$(seq 300); do [ -e '${go}' ] && break; sleep 0.2; done" \
        -ex detach > "${dir}-gdb.log" 2>&1 &
    debugger=$!
    for _ in $(seq 120); do
        grep -q '^Breakpoint 1 at ' "${dir}-gdb.log" && return
        kill -0 "${debugger}" 2> /dev/null || break
        sleep 0.5
    done
    cat "${dir}-gdb.log"
    fail 'gdb did not install the worker finish breakpoint'
}

wait_finish_hold() {
    for _ in $(seq 120); do
        [ -e "${held}" ] && return
        kill -0 "${debugger}" 2> /dev/null || break
        sleep 0.5
    done
    cat "${dir}-gdb.log"
    fail 'gdb did not hold the worker at finish'
}

release_finish() {
    touch "${go}"
    wait "${debugger}" || { cat "${dir}-gdb.log"; fail 'gdb failed'; }
}

# Post-data must leave no copy of the follow publication on the target.
cleanup() {
    settled "${label}"
    wait_slots_inactive
    pgcopydb stream cleanup --dir "${dir}" > "${dir}-cleanup.log" 2>&1 ||
        { cat "${dir}-cleanup.log"; echo "FAIL ${label}: cleanup" >&2; exit 1; }
    check "${label} objects left after cleanup" '0 0 0 0' \
          "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots') $(sql "${SRC}" -c 'select count(*) from pg_publication') $(sql "${TGT}" -c 'select count(*) from pg_replication_origin') $(sql "${TGT}" -c 'select count(*) from pg_publication')"
}

pgcopydb ping

sql "${SRC}" -c 'create database ep_wal'
sql "${WAL}" -c 'create extension pg_walinspect'

sql "${SRC}" <<'SQL'
create schema ep;
create table ep.a(id bigint primary key, v text);
create table ep.b(id bigint primary key, v text);
create table ep.c(id bigint primary key, v text);
create table ep.r(id bigint primary key, v text) partition by range (id);
create table ep.r1 partition of ep.r for values from (0) to (1000000);
create table ep.x(id bigint primary key, v text);
create table ep.k(id bigint, v text);
insert into ep.a select i, 'seed' from generate_series(1, 10) i;
insert into ep.b select i, 'seed' from generate_series(1, 10) i;
insert into ep.c select i, 'seed' from generate_series(1, 10) i;
insert into ep.r select i, 'seed' from generate_series(1, 10) i;
SQL

interleaved() {
    start interleaved 2
    local w0 w1 xpid xp yx yf xf xe first_write midpoint blocker wait_pid tick observed
    local file="${dir}.assignments" segments
    w0=$(process 'apply 0'); w1=$(process 'apply 1')
    pause_process "${w0}"; pause_process "${w1}"
    mkfifo "${dir}.in"
    PGAPPNAME=ep_g16_x psql -XAtq -v ON_ERROR_STOP=1 -d "${SRC}" <"${dir}.in" >"${dir}.x" 2>&1 &
    xpid=$!
    exec 4>"${dir}.in"
    echo "begin; insert into ep.b values(601,'long'); select txid_current()%4294967296, pg_current_wal_insert_lsn();" >&4
    for _ in $(seq 100); do
        grep -Eq '^[0-9]+[|][0-9A-F]+/[0-9A-F]+' "${dir}.x" && break
        sleep 0.1
    done
    IFS='|' read -r xp first_write < "${dir}.x"
    [[ ${xp} =~ ^[0-9]+$ && -n ${first_write} ]] || fail 'long transaction did not begin'
    yx=$(sql "${SRC}" -c "begin; insert into ep.a values(600,'short'); insert into ep.c values(600,'short'); select txid_current()%4294967296; commit")
    echo "insert into ep.x values(601,'long'); commit;" >&4
    exec 4>&-
    wait "${xpid}" || fail 'long transaction did not commit'
    for _ in $(seq 120); do
        segments=("${dir}"/cdc/*.asg)
        if [[ -f ${segments[0]} ]]; then
            cat "${segments[@]}" >"${file}"
            [[ $(wc -c < "${file}") -ge 54 ]] && break
        fi
        sleep 0.2
    done
    [[ -f ${file} && $(wc -c < "${file}") -ge 54 ]] || fail 'interleaved assignments not recorded'
    check 'short and long transactions assigned to different workers' '0 1' \
          "$(od -An -tu1 -j 16 -N 1 "${file}" | xargs) $(od -An -tu1 -j 43 -N 1 "${file}" | xargs)"
    pgcopydb list spool --json --dir "${dir}" >"${dir}.index"
    yf=$(jq -er --argjson xid "${yx}" '.[]|select(.xid==$xid and .seq==1)|.end_lsn' "${dir}.index")
    read -r xf xe < <(jq -er --argjson xid "${xp}" '.[]|select(.xid==$xid and .seq==2)|[.final_lsn,.end_lsn]|@tsv' "${dir}.index")
    midpoint=$(sql "${SRC}" -c "select '${xf}'::pg_lsn + floor(('${xe}'::pg_lsn-'${xf}'::pg_lsn)/2)")
    check 'cut admits short commit and long BEGIN but excludes long commit' t \
          "$(sql "${SRC}" -c "select '${first_write}'::pg_lsn < '${yf}'::pg_lsn and '${yf}'::pg_lsn <= '${xf}'::pg_lsn and '${xf}'::pg_lsn <= '${midpoint}'::pg_lsn and '${midpoint}'::pg_lsn < '${xe}'::pg_lsn")"
    set_endpos "${midpoint}"
    wait_log 1 "endpos is now set to ${midpoint}"
    # Worker 0 holds completion back while worker 1 independently evaluates its cut.
    mkfifo "${dir}.lock"
    psql -XAtq -v ON_ERROR_STOP=1 -d "${TGT}" <"${dir}.lock" >"${dir}.held" 2>&1 &
    blocker=$!
    exec 5>"${dir}.lock"
    echo "begin; lock table ep.a in access exclusive mode; select 'held';" >&5
    for _ in $(seq 60); do grep -qx held "${dir}.held" && break; sleep 0.1; done
    grep -qx held "${dir}.held" || fail 'third session did not hold short table'
    tick=$(sql "${TGT}" -c 'select clock_timestamp()')
    kill -CONT "${w0}" "${w1}"
    for _ in $(seq 100); do
        wait_pid=$(sql "${TGT}" -c "select count(*) from pg_stat_activity where application_name like '%follow apply 0%' and wait_event_type='Lock'")
        [[ ${wait_pid} == 1 ]] && break
        sleep 0.1
    done
    check 'worker zero reached the eligible transaction' 1 "${wait_pid}"
    for _ in $(seq 160); do
        observed=$(sql "${TGT}" -c "select exists(select 1 from pg_stat_activity where application_name like '%follow apply 1%' and state_change > '${tick}' and lower(query)='select 1') or exists(select 1 from ep.b where id=601)")
        [[ ${observed} == t ]] && break
        sleep 0.1
    done
    check 'worker one evaluated its independent assignment' t "${observed}"
    echo 'commit;' >&5; exec 5>&-; wait "${blocker}"
    finish 120
    local seen
    seen=$(sql "${TGT}" -At -c "select (select count(*) from ep.b where id=601),(select count(*) from ep.x where id=601)")
    if [[ ${seen} != '0|0' ]]; then
        echo 'FAIL: transaction committing above the cut reached the target' >&2
        exit 1
    fi
    [[ ${rc} == 0 ]] || fail "two-worker finish exited ${rc}"
    check 'both eligible rows reached target' '1|1' \
          "$(sql "${TGT}" -c "select (select count(*) from ep.a where id=600),(select count(*) from ep.c where id=600)")"
    cleanup
    echo 'PASS: two overlapping transactions obey their commit cut'
}
case ${CASE:-all} in
    all) interleaved ;;
    interleaved) interleaved; exit 0 ;;
    *) fail "unknown case ${CASE}" ;;
esac

# Raise the requested end after one worker has already moved its origin.
start raise
peer0=$(process 'apply 0') || fail 'no apply worker 0'
peer1=$(process 'apply 1') || fail 'no apply worker 1'
hold_finish
sql "${SRC}" -c "insert into ep.a values (201, 'e1')" -c "insert into ep.b values (201, 'e1')"
e1=$(flush_lsn)
set_endpos "${e1}"
wait_finish_hold
for _ in $(seq 60); do
    if ! kill -0 "${peer0}" 2> /dev/null && ! kill -0 "${peer1}" 2> /dev/null; then
        break
    fi
    sleep 0.5
done
if kill -0 "${peer0}" 2> /dev/null || kill -0 "${peer1}" 2> /dev/null; then
    fail 'peer did not finish at first endpos'
fi
check 'origins while one worker is held' "${S}=t ${S}_w1=t ${S}_w2=f" "$(origins_at "${e1}")"
sql "${SRC}" -c "insert into ep.a values (202, 'e2')" -c "insert into ep.b values (202, 'e2')"
e2=$(flush_lsn)
check 'raised endpos' t "$(lsn_cmp "${e2}" '>' "${e1}")"
set_endpos "${e2}"
release_finish
done_at "${e2}"
check 'rows at first endpos' '1 1' "$(rows "${TGT}" 201)"
check 'rows at raised endpos' '1 1' "$(rows "${TGT}" 202)"
all_at "${e2}"
cleanup
echo 'OK raising endpos restarts a cohort whose workers began to finish'

# A large COMMIT record provides a position strictly between its endpoints.
start straddle
fifo=/tmp/straddle.fifo
mkfifo "${fifo}"
PGAPPNAME=ep_straddle psql -X -q -At -v ON_ERROR_STOP=1 -d "${SRC}" < "${fifo}" > /tmp/straddle.out 2>&1 &
tx=$!
exec 4> "${fifo}"
cat >&4 <<'SQL'
begin;
do $$ begin for i in 1..10000 loop begin insert into ep.b values (700000 + i, 't'); exception when unique_violation then null; end; end loop; end $$;
SQL
for _ in $(seq 120); do
    [ "$(sql "${SRC}" -c "select state from pg_stat_activity where application_name = 'ep_straddle'")" = 'idle in transaction' ] && break
    sleep 0.5
done
read -r txid before < <(sql "${SRC}" -F ' ' -c "select backend_xid, pg_current_wal_insert_lsn() from pg_stat_activity where application_name = 'ep_straddle' and state = 'idle in transaction'") ||
    fail 'transaction did not reach COMMIT'
recv=$(process receive) || fail 'no shared receiver'
pause_process "${recv}"
stopped=${SECONDS}
echo 'commit;' >&4
exec 4>&-
wait "${tx}" || { cat /tmp/straddle.out; fail 'straddling transaction failed'; }
read -r commit_start commit_end < <(commit_record "${before}" "${txid}") || fail 'no straddling COMMIT'
mid=$(sql "${SRC}" -c "select '${commit_start}'::pg_lsn + floor(('${commit_end}'::pg_lsn - '${commit_start}'::pg_lsn) / 2)")
check 'endpos within the COMMIT record' 't t' \
      "$(lsn_cmp "${commit_start}" '<' "${mid}") $(lsn_cmp "${mid}" '<' "${commit_end}")"
set_endpos "${mid}"
# The next feedback must reread endpos before processing the COMMIT.
while [ $((SECONDS - stopped)) -le 11 ]; do sleep 0.5; done
kill -CONT "${recv}"
done_at "${mid}"
grep -qF "Endpos ${mid} lies inside the COMMIT record of xid ${txid} at ${commit_start}" "${log}" ||
    fail 'receiver did not see endpos within the COMMIT record'
check 'rows excluded at the first endpos' 0 "$(sql "${TGT}" -c 'select count(*) from ep.b where id > 700000')"
all_at "${commit_start}"
set_endpos "${commit_end}"
resume
done_at "${commit_end}"
check 'rows at the raised endpos' 10000 "$(sql "${TGT}" -c 'select count(*) from ep.b where id > 700000')"
all_at "${commit_end}"
cleanup
echo 'OK a cut inside a COMMIT record preserves the transaction for resume'

start lower
lower=$(flush_lsn)
sql "${SRC}" -c "insert into ep.a values (301, 'w')" -c "insert into ep.b values (301, 'w')"
wait_applied 301
applied=$(sql "${TGT}" -c 'select pg_replication_origin_progress(roname, true) from pg_replication_origin order by 1 desc limit 1')
check 'committed changes beyond the requested endpos' t "$(lsn_cmp "${applied}" '>' "${lower}")"
set_endpos "${lower}"
done_at "${lower}"
check 'rows applied before lowering the request' '1 1' "$(rows "${TGT}" 301)"
check 'all origins cover the previously committed changes' t \
      "$(sql "${TGT}" -c "select count(*) = 3 and bool_and(pg_replication_origin_progress(roname, true) >= '${applied}') from pg_replication_origin")"
cleanup
echo 'OK lowering endpos preserves the committed changes'

start quiet
sql "${SRC}" -c "insert into ep.a values (1401, 'w')" -c "insert into ep.b values (1401, 'w')"
wait_applied 1401
e=$(flush_lsn)
wait_walsender "${e}"
set_endpos "${e}"
done_at "${e}"
all_at "${e}"
cleanup
echo 'OK a quiet source stops every worker at endpos'

# Stop with the receiver unable to observe the requested endpos.
row_id=400
for stop in sigterm receive; do
    row_id=$((row_id + 1))
    start "${stop}"
    recv=$(process receive) || fail 'no shared receiver'
    check 'interruption rows are fresh on the source' '0 0' "$(rows "${SRC}" "${row_id}")"
    before=$(origins)
    pause_process "${recv}"
    sql "${SRC}" -c "insert into ep.a values (${row_id}, 'w')" \
        -c "insert into ep.b values (${row_id}, 'w')"
    e=$(flush_lsn)
    set_endpos "${e}"
    if [ "${stop}" = sigterm ]; then
        supervisor=$(process '') || fail 'no follow supervisor'
        kill -TERM "${supervisor}"
        wait_log 1 'Single-slot follow was asked to stop'
    else
        kill -TERM "${recv}"
    fi
    kill -CONT "${recv}" 2> /dev/null || true
    unfinished
    check 'no origin moved on interruption' "${before}" "$(origins)"
    check 'interrupted rows still pending' '0 0' "$(rows "${TGT}" "${row_id}")"
    resume
    done_at "${e}"
    check 'resumed rows' '1 1' "$(rows "${TGT}" "${row_id}")"
    all_at "${e}"
    cleanup
    echo "OK ${stop} leaves pending rows for resume"
done

start lost
hold_finish
sql "${SRC}" -c "insert into ep.a values (901, 'w')" -c "insert into ep.b values (901, 'w')"
e=$(flush_lsn)
set_endpos "${e}"
wait_finish_hold
session="application_name like 'pgcopydb[${apply}]%'"
before=$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")
check 'worker has an origin move pending' t "$(lsn_cmp "${before}" '<' "${e}")"
check 'worker target sessions terminated' t \
      "$(sql "${TGT}" -c "select count(*) > 0 and bool_and(pg_terminate_backend(pid, 5000)) from pg_stat_activity where ${session}")"
release_finish
unfinished
wait_log 1 'Single-slot apply process .* exited early'
check 'lost session left worker origin unchanged' "${before}" \
      "$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")"
resume
done_at "${e}"
check 'rows after lost session and resume' '1 1' "$(rows "${TGT}" 901)"
all_at "${e}"
cleanup
echo 'OK loss of a worker target session prevents completion'

# The dispatcher must send durable work below endpos before origins can finish.
start drain
dispatcher=$(process dispatch) || fail 'no dispatcher'
before=$(origins)
pause_process "${dispatcher}"
sql "${SRC}" -c "insert into ep.a values (1001, 'spooled')" -c "insert into ep.b values (1001, 'spooled')"
e=$(flush_lsn)
wait_walsender "${e}"
set_endpos "${e}"
wait_log 1 "streamCloseFile: receive done at ${e},"
check 'unassigned rows still pending' '0 0' "$(rows "${TGT}" 1001)"
check 'origins before draining' "${before}" "$(origins)"
supervisor=$(process '') || fail 'no follow supervisor'
kill -TERM "${supervisor}"
wait_log 1 'Single-slot follow was asked to stop'
kill -CONT "${dispatcher}" 2> /dev/null || true
unfinished
check 'interrupted drain left origins unchanged' "${before}" "$(origins)"
resume
done_at "${e}"
check 'rows applied after draining on resume' '1 1' "$(rows "${TGT}" 1001)"
all_at "${e}"
cleanup
echo 'OK receive completion cannot skip pending work in the raw spool'

# A relation added after follow starts still reaches the target.
start partition
part='create table ep.r2 partition of ep.r for values from (2000000) to (3000000)'
sql "${TGT}" -c "${part}"
sql "${SRC}" -c "${part}" \
             -c "insert into ep.r select i, 'new' from generate_series(2000001, 2000100) i" \
             -c "update ep.r set v = 'updated' where id between 2000001 and 2000010" \
             -c "delete from ep.r where id between 2000091 and 2000100" \
             -c "insert into ep.a values (1101, 'w')" -c "insert into ep.k values (1101, 'w')"
e=$(flush_lsn)
set_endpos "${e}"
done_at "${e}"
all_at "${e}"
check 'rows of ep.r2 on the target' '90 10' \
      "$(sql "${TGT}" -F ' ' -c "select count(*), count(*) filter (where v = 'updated') from ep.r2")"
canary
pgcopydb compare data --dir /tmp/partition-compare > /tmp/partition-compare.log 2>&1 ||
    { cat /tmp/partition-compare.log; fail 'compare data after a new partition'; }
cleanup
echo "OK a partition created during the run reaches the target"

no_pgcopydb 'the suite'
