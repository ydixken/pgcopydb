#! /bin/bash

set -euo pipefail

if [[ -n ${PGCOPYDB_TEST_BINARY_DIR:-} ]]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

# Interrupt the single-slot pipeline after a durable target COMMIT, during
# receive, and at the supervisor. Keyless rows expose duplicate replay.

src_base=${PGCOPYDB_SOURCE_PGURI%/*}
tgt_base=${PGCOPYDB_TARGET_PGURI%/*}
S=pgcopydb
BAD_STATE=3
tc=setup
pid=
writer_pid=

on_exit() {
    local status=$?
    trap - EXIT
    touch /tmp/stop
    test -z "${writer_pid}" || wait "${writer_pid}" 2> /dev/null || true
    pkill -KILL -x pgcopydb 2> /dev/null || true
    exit "${status}"
}
trap on_exit EXIT

fail() {
    local log
    for log in /tmp/"${tc}"/*.log; do
        test ! -f "${log}" || { echo "==> ${log}"; tail -n 40 "${log}"; }
    done
    echo "FAIL [${tc}]: $*" >&2
    exit 1
}

src() { timeout 60s psql -X -q -At -v ON_ERROR_STOP=1 -d "${PGCOPYDB_SOURCE_PGURI}" "$@"; }
tgt() { timeout 60s psql -X -q -At -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}" || fail "${1}"; }
lite() { timeout 10s sqlite3 -readonly -init /dev/null -batch -noheader "$1" "$2"; }

# expect code "message" log command...: exits with code and logs the message;
# a refusal that regresses into a running follow exits 124
expect() {
    local want=$1 msg=$2 log=/tmp/${tc}/$3.log rc=0
    shift 3
    timeout 120 "$@" > "${log}" 2>&1 || rc=$?
    if [ "${rc}" -ne "${want}" ] || ! grep -qF -- "${msg}" "${log}"; then
        cat "${log}"
        fail "want exit ${want} and \"${msg}\", got exit ${rc}: $*"
    fi
    echo "OK exit ${rc}: $*"
}

# pgrep exits 1 when nothing matches, and 2 or more when it failed to look
settled() {
    local rc=0
    for _ in $(seq 30); do
        pgrep -x pgcopydb > /dev/null || break
        sleep 0.5
    done
    pgrep -a -x pgcopydb || rc=$?
    [ "${rc}" -eq 1 ] || fail "pgcopydb processes are left after $1, pgrep exit ${rc}"
}

# the walsender of a stopped worker lets go of its slot a little later
wait_slots_inactive() {
    for _ in $(seq 60); do
        [ "$(src -c 'select count(*) from pg_replication_slots where active')" -eq 0 ] && return
        sleep 0.5
    done
    fail 'replication slots still active'
}

slots() { src -c "select string_agg(slot_name, ',' order by slot_name collate \"C\") from pg_replication_slots where database = current_database() and slot_name not in ('rspare', 'rrestore')"; }
pubs() { src -c "select string_agg(pubname, ',' order by pubname collate \"C\") from pg_publication"; }
origins() { tgt -c "select string_agg(roname, ',' order by roname collate \"C\") from pg_replication_origin"; }

# Position of the original slot in the catalog, before receive started.
slot_lsn() { lite "$1/schema/source.db" "select printf('%X/%X', lsn >> 32, lsn & 4294967295) from replication_slot"; }

begin_case() {
    tc=$1
    local db=r_${tc//-/_}
    export PGCOPYDB_SOURCE_PGURI=${src_base}/${db}
    export PGCOPYDB_TARGET_PGURI=${tgt_base}/${db}
    mkdir -p "/tmp/${tc}"
    echo "=== ${tc}"
    psql -X -q -v ON_ERROR_STOP=1 -d "${src_base}/postgres" -c "create database ${db}"
    psql -X -q -v ON_ERROR_STOP=1 -d "${tgt_base}/postgres" -c "create database ${db}"
}

# counts tables: count and md5 of every table, on source and target
counts() {
    local t out=''
    for t in $2; do
        out="${out} ${t}:$($1 -c "select count(*) || ':' || md5(coalesce(string_agg(x::text, ',' order by x::text), '')) from ${t} x")"
    done
    echo "${out# }"
}

start_writer() {
    rm -f /tmp/stop
    (
        i=0
        while [ ! -e /tmp/stop ]; do
            i=$((i + 1))
            round "${i}"
        done
        echo "${i}" > "/tmp/${tc}/rounds"
    ) &
    writer_pid=$!
}

stop_writer() {
    touch /tmp/stop
    wait "${writer_pid}"
    writer_pid=
    echo "writer committed $(cat "/tmp/${tc}/rounds") transactions"
}

running() {
    for _ in $(seq 240); do
        [ "$(pgrep -c -f '^pgcopydb: follow receive( |$)' || true)" -eq 1 ] &&
            [ "$(pgrep -c -f '^pgcopydb: follow dispatch( |$)' || true)" -eq 1 ] &&
            [ "$(pgrep -c -f '^pgcopydb: follow apply [0-9]+( |$)' || true)" -eq 3 ] && return
        kill -0 "${pid}" 2> /dev/null || break
        sleep 0.5
    done
    fail 'the single-slot processes did not start'
}

# stopped what: the run of pid exits with an error within 60 s
stopped() {
    local rc=124
    for _ in $(seq 120); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            break
        fi
        sleep 0.5
    done
    [ "${rc}" -ne 0 ] && [ "${rc}" -ne 124 ] || fail "$1 left exit ${rc}"
    pid=
    settled "$1"
    wait_slots_inactive
    echo "OK $1 stopped the run, exit ${rc}"
}

# finished log: the run of pid exits 0 within 120 s
finished() {
    local rc=124
    for _ in $(seq 240); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            break
        fi
        sleep 0.5
    done
    [ "${rc}" -eq 0 ] || { cat "$1"; fail "the run exited ${rc}"; }
    pid=
    settled 'a finished run'
    wait_slots_inactive
}

# gdb_kill pid ignore finish breakpoint: attach to pid and kill it at the
# breakpoint, after the function returned when finish is 1
gdb_kill() {
    rm -f "/tmp/${tc}/gdb-armed"
    timeout 120s sudo -n gdb -q -batch -p "$1" \
        -ex "set \$finish = $3" -ex "break $4" -ex "ignore 1 $2" \
        -ex "shell touch /tmp/${tc}/gdb-armed" -x /usr/src/pgcopydb/attach-kill.gdb > "/tmp/${tc}/gdb.log" 2>&1 ||
        { local rc=$?; cat "/tmp/${tc}/gdb.log"; fail "gdb exited ${rc}"; }
    grep -q '^KILLED-AT-BREAKPOINT$' "/tmp/${tc}/gdb.log" ||
        { cat "/tmp/${tc}/gdb.log"; fail "pid $1 did not reach $4"; }
}

# gdb_run breakpoint ignore log command...: run command and kill it at the
# breakpoint
gdb_run() {
    local bp=$1 ignore=$2 log=/tmp/${tc}/$3.log
    shift 3
    timeout 120s gdb -q -batch -ex "break ${bp}" -ex "ignore 1 ${ignore}" \
        -x /usr/src/pgcopydb/kill-at.gdb --args "$@" > "${log}" 2>&1 ||
        { cat "${log}"; fail "gdb exited $?"; }
    grep -q '^KILLED-AT-BREAKPOINT$' "${log}" || { cat "${log}"; fail "$* did not reach ${bp}"; }
    settled "a kill at ${bp}"
    wait_slots_inactive
}

pgcopydb ping

#
# kills: clone --follow, then resume after each kill, under a steady load
#
round() {
    src -1 -c "insert into rs.hot(n) values ($1)" \
           -c "update rs.acct set balance = balance + 1 where id = $1 % 50" \
           -c "insert into rs.evt values ($1, 'ins'), ($1, 'ins')" \
           -c "delete from rs.evt where id = $1 - 7" \
           -c "insert into rs.p values ($1, $1 % 2000)"
}

# Read the worker byte from the indexed transaction's assignment record.
# The prefix has 19 bytes and each wait adds 9 bytes to the 27-byte record.
assigned_worker() {
    local file=$1 seq=$2 offset=0 actual byte
    local -a bytes
    while read -ra bytes <<< "$(od -An -v -t u1 -j "${offset}" -N 19 "${file}" | xargs)" &&
          [ "${#bytes[@]}" -eq 19 ]; do
        actual=0
        for byte in "${bytes[@]:0:8}"; do
            actual=$((actual * 256 + byte))
        done
        if [ "${actual}" -eq "${seq}" ]; then
            echo "${bytes[16]}"
            return
        fi
        offset=$((offset + 27 + 9 * bytes[18]))
    done
    return 1
}

kills() {
    begin_case kills
    local dir=/tmp/kills/run log lsn apid rpid tables row segment seq assignment previous
    local end start flush
    tables='rs.acct rs.evt rs.hot rs.p1 rs.p2'
    local ww=(--wal-workers 3)

    src <<'SQL'
create schema rs;
create table rs.hot(id bigserial primary key, n bigint not null);
create table rs.acct(id integer primary key, balance bigint not null);
create table rs.evt(id bigint not null, kind text not null);
alter table rs.evt replica identity full;
create table rs.p(id integer not null, k integer not null, primary key (k, id)) partition by range (k);
create table rs.p1 partition of rs.p for values from (0) to (1000);
create table rs.p2 partition of rs.p for values from (1000) to (2000);
insert into rs.hot(n) select i from generate_series(1, 100) i;
insert into rs.acct select i, 0 from generate_series(0, 49) i;
insert into rs.evt select i, 'seed' from generate_series(-10, 0) i;
insert into rs.p select -i, i from generate_series(1, 1999) i;
SQL

    # The spare predates the recorded replication slot position.
    src -c "select pg_create_logical_replication_slot('rspare', 'pgoutput')" > /dev/null
    src -c 'insert into rs.hot(n) values (0)'

    start_writer
    log=/tmp/kills/clone.log
    pgcopydb clone --follow --dir "${dir}" "${ww[@]}" > "${log}" 2>&1 &
    pid=$!
    running
    check 'one source migration slot' "${S}" "$(slots)"
    check 'one publication' "${S}" "$(pubs)"
    check 'three worker origins' "${S},${S}_w1,${S}_w2" "$(origins)"

    # Kill immediately after the target makes the COMMIT durable and before
    # the worker publishes its progress to the supervisor.
    apid=$(pgrep -f '^pgcopydb: follow apply 0( |$)') || fail 'no apply worker 0'
    gdb_kill "${apid}" 2 1 pgsql_replication_origin_xact_commit
    lsn=$(sed -n 's/^origin_lsn = 0x[0-9a-f]* "\(.*\)"$/\1/p' /tmp/kills/gdb.log)
    test -n "${lsn}" || fail 'no origin_lsn at the breakpoint'
    stopped 'a killed apply'
    check 'origin of worker 0 at the killed COMMIT' "${lsn}" \
          "$(tgt -c "select pg_replication_origin_progress('${S}', true)")"
    previous=$(pgcopydb stream sentinel get --replay-lsn --dir "${dir}")
    check 'killed COMMIT is ahead of the recorded checkpoint' t \
          "$(src -c "select '${lsn}'::pg_lsn > '${previous}'")"

    row=$(pgcopydb list spool --json --dir "${dir}" |
        jq -er --arg lsn "${lsn}" '.[] | select(.end_lsn == $lsn) | [.segment, .seq] | @tsv') ||
        fail 'the durable index is missing the killed COMMIT'
    read -r segment seq <<< "${row}"
    assignment="${dir}/cdc/${segment}.asg"
    check 'the killed COMMIT was assigned to worker 0' 0 "$(assigned_worker "${assignment}" "${seq}")"

    expect "${BAD_STATE}" 'expected a performance setup with 2 WAL workers, found 3' other-n \
           pgcopydb follow --resume --not-consistent --dir "${dir}" --wal-workers 2
    mv "${assignment}" "${assignment}.saved"
    expect "${BAD_STATE}" 'no assignment or certified finish' lost-assignment \
           pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"
    test ! -e "${assignment}" || fail 'the refused resume recreated the missing assignment'
    mv "${assignment}.saved" "${assignment}"
    settled 'the refused resumes'

    # A spare preserves the real slot's position for the failed-slot controls.
    src -c "select pg_copy_logical_replication_slot('${S}', 'rrestore')" > /dev/null
    expect_slot() {
        src -c "select pg_drop_replication_slot('${S}')" -c "$1" > /dev/null
        expect "${BAD_STATE}" "$2" "$3" pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"
        check "$3: source slot kept" "${S}" "$(slots)"
    }
    expect_slot "select pg_create_logical_replication_slot('${S}', 'test_decoding')" \
                "Replication slot \"${S}\" uses plugin test_decoding" wrong-plugin
    check 'spare slot below the recorded LSN' t \
          "$(src -c "select confirmed_flush_lsn < '$(slot_lsn "${dir}")' from pg_replication_slots where slot_name = 'rspare'")"
    expect_slot "select pg_copy_logical_replication_slot('rspare', '${S}')" \
                ", below $(slot_lsn "${dir}")" below-lsn
    src -c "select pg_drop_replication_slot('${S}')" \
        -c "select pg_copy_logical_replication_slot('rrestore', '${S}')" \
        -c "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name in ('rspare', 'rrestore')" > /dev/null

    # A queued index record proves the flush has a complete transaction to lose.
    log=/tmp/kills/resume-1.log
    pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}" > "${log}" 2>&1 &
    pid=$!
    running
    rpid=$(pgrep -P "${pid}" -f '^pgcopydb: follow receive( |$)') || fail 'no single-slot receive'
    gdb_kill "${rpid}" 0 0 'spool_writer_flush if writer->pendingIndex.len > 0'
    stopped 'a killed receive'
    check 'resume kept the killed COMMIT on the same worker' 0 "$(assigned_worker "${assignment}" "${seq}")"

    log=/tmp/kills/resume-2.log
    pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}" > "${log}" 2>&1 &
    pid=$!
    running
    kill -KILL "${pid}"
    stopped 'a killed supervisor'

    # the last resume reaches endpos with the load stopped
    log=/tmp/kills/resume-3.log
    pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}" > "${log}" 2>&1 &
    pid=$!
    running
    stop_writer
    pgcopydb stream sentinel set endpos --current --dir "${dir}" > /dev/null
    finished "${log}"
    grep -qF 'Follow mode is now done, 3 WAL workers reached endpos' "${log}" || fail 'not every worker reached endpos'

    end=$(lite "${dir}/schema/source.db" 'select endpos from sentinel where id = 1')
    check 'final durable worker origins' "${S}=${end},${S}_w1=${end},${S}_w2=${end}" \
          "$(tgt -c "select string_agg(roname || '=' || pg_replication_origin_progress(roname, true),
                                       ',' order by roname collate \"C\")
                     from pg_replication_origin where roname in ('${S}', '${S}_w1', '${S}_w2')")"
    start=$(lite "${dir}/schema/source.db" 'select startpos from sentinel where id = 1')
    flush=$(lite "${dir}/schema/source.db" 'select flush_lsn from sentinel where id = 1')
    check "inactive source slot confirmation is between ${start} and ${flush}" t \
          "$(src -c "select confirmed_flush_lsn between '${start}'::pg_lsn and '${flush}'::pg_lsn
                     from pg_replication_slots where slot_name = '${S}' and database = current_database()
                       and plugin = 'pgoutput' and not active")"

    check 'per-table counts and contents' "$(counts src "${tables}")" "$(counts tgt "${tables}")"
    check 'keyless rows applied once' 0 \
          "$(tgt -c "select count(*) from (select id from rs.evt where id > 0 group by id having count(*) <> 2) x")"
    check 'rounds replayed' t "$(tgt -c "select count(*) > 120 from rs.hot")"

    # vacuity guard: an unchanged resume passes the slot checks
    expect 0 'was previously reached' finished \
           pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"

    # An invalidated slot must be refused even if the endpos was reached.
    wait_slots_inactive
    src -c "alter system set max_slot_wal_keep_size = '1MB'" -c 'select pg_reload_conf()' > /dev/null
    for _ in $(seq 30); do
        [ "$(src -c "select wal_status from pg_replication_slots where slot_name = '${S}'")" = lost ] && break
        src -c 'create table if not exists rs.wal(v text)' \
            -c "insert into rs.wal select repeat('x', 1000) from generate_series(1, 2000)" \
            -c 'select pg_switch_wal()' -c 'checkpoint' > /dev/null
    done
    check 'source slot invalidated' lost \
          "$(src -c "select wal_status from pg_replication_slots where slot_name = '${S}'")"
    expect "${BAD_STATE}" 'is invalidated' invalidated \
           pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"
    src -c 'alter system reset max_slot_wal_keep_size' -c 'select pg_reload_conf()' > /dev/null

    expect 0 "Dropping replication slot \"${S}\"" cleanup pgcopydb stream cleanup --dir "${dir}"
    check 'objects left' '||' "$(slots)|$(pubs)|$(origins)"
    echo "PASS [${tc}]"
}

assignment_resume() {
    begin_case assignment
    local dir=/tmp/assignment/run log=/tmp/assignment/clone.log
    local w1 debugger blocker w segment seq commit_lsn held_w start seed ended rc
    src -c 'create table pending(id integer primary key)' \
        -c 'create table committed(id integer primary key)'
    pgcopydb clone --follow --wal-workers 3 --dir "${dir}" >"${log}" 2>&1 &
    pid=$!
    running
    start=$(slot_lsn "${dir}")
    src -c 'insert into pending values(1)'
    for _ in $(seq 160); do
        seed=$(tgt -c "select pg_replication_origin_progress('${S}', true)")
        held_w=$(pgcopydb stream sentinel get --replay-lsn --dir "${dir}")
        [[ ${seed} != "${start}" && ${held_w} == "${seed}" &&
           $(tgt -c 'select count(*) from pending') == 1 ]] && break
        sleep 0.2
    done
    check 'seed reached target' 1 "$(tgt -c 'select count(*) from pending')"
    check 'seed checkpoint exceeds the original slot position' t \
          "$(src -c "select '${seed}'::pg_lsn > '${start}'::pg_lsn")"
    check 'seed reached stored W' "${seed}" "${held_w}"

    # The earlier pending commit keeps W below the durable commit on worker 1.
    mkfifo "/tmp/${tc}/holder.in"
    psql -XAtq -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" \
        <"/tmp/${tc}/holder.in" >"/tmp/${tc}/holder.out" 2>&1 &
    blocker=$!
    exec 3>"/tmp/${tc}/holder.in"
    echo "begin; lock table pending in access exclusive mode; select 'held';" >&3
    for _ in $(seq 100); do grep -qx held "/tmp/${tc}/holder.out" && break; sleep 0.1; done
    grep -qx held "/tmp/${tc}/holder.out" || fail 'target lock was not acquired'
    src -c 'insert into pending values(2)'
    for _ in $(seq 100); do
        w=$(tgt -c "select count(*) from pg_stat_activity where application_name like '%follow apply 0%' and wait_event_type='Lock'")
        [[ ${w} == 1 ]] && break
        sleep 0.1
    done
    check 'worker 0 holds the earlier assignment' 1 "${w}"
    w1=$(pgrep -f '^pgcopydb: follow apply 1( |$)') || fail 'missing apply worker 1'
    gdb_kill "${w1}" 0 1 pgsql_replication_origin_xact_commit &
    debugger=$!
    for _ in $(seq 160); do
        [[ -e /tmp/${tc}/gdb-armed ]] && break
        kill -0 "${debugger}" || break
        sleep 0.1
    done
    [[ -e /tmp/${tc}/gdb-armed ]] || fail 'commit breakpoint was not armed'
    src -c 'insert into committed values(3)'
    wait "${debugger}"
    # Abort the blocked transaction before its client can finish the in-flight COMMIT.
    tgt -c "select pg_terminate_backend(pid) from pg_stat_activity where application_name like '%follow apply 0%' and wait_event_type='Lock'" >/dev/null
    stopped 'kill after the durable peer commit'
    commit_lsn=$(tgt -c "select pg_replication_origin_progress('${S}_w1',true)")
    check 'durable killed row exists once' 1 "$(tgt -c 'select count(*) from committed where id=3')"
    check 'stored W remains behind the killed commit' t \
          "$(src -c "select '${held_w}'::pg_lsn = '$(pgcopydb stream sentinel get --replay-lsn --dir "${dir}")' and '${held_w}'::pg_lsn < '${commit_lsn}'")"
    read -r segment seq < <(pgcopydb list spool --json --dir "${dir}" |
        jq -er --arg lsn "${commit_lsn}" '.[] | select(.end_lsn==$lsn) | [.segment,.seq] | @tsv')
    check 'killed assignment differs from a fresh round-robin choice' 3 "${seq}"
    check 'the killed commit belongs to worker 1' 1 "$(assigned_worker "${dir}/cdc/${segment}.asg" "${seq}")"

    # Worker 2 has not advanced to that LSN. Reassigning the recovered row there
    # attempts its INSERT again, even though worker 1's origin covers it.
    check 'worker 2 has not applied the killed commit' t \
          "$(tgt -c "select pg_replication_origin_progress('${S}_w2',true) < '${commit_lsn}'::pg_lsn")"
    pgcopydb stream sentinel set endpos --current --dir "${dir}" >/dev/null
    log=/tmp/assignment/resume.log
    pgcopydb follow --resume --not-consistent --dir "${dir}" --wal-workers 3 3>&- >"${log}" 2>&1 &
    pid=$!
    echo 'commit;' >&3
    exec 3>&-
    wait "${blocker}"
    ended=$((SECONDS + 90))
    while kill -0 "${pid}" 2>/dev/null; do
        (( SECONDS < ended )) || fail 'assignment resume timed out'
        sleep 0.2
    done
    rc=0
    wait "${pid}" || rc=$?
    pid=
    if grep -Eq 'duplicate key value violates unique constraint "committed_pkey"' "${log}"; then
        echo 'FAIL: resumed worker replayed the already committed row' >&2
        exit 1
    fi
    (( rc == 0 )) || fail "assignment resume exited ${rc}"
    check 'pending row and committed row persisted once' '1,2|3' \
          "$(tgt -c "select (select string_agg(id::text,',' order by id) from pending),(select string_agg(id::text,',' order by id) from committed)")"
    wait_slots_inactive
    pgcopydb stream cleanup --dir "${dir}"
    echo 'PASS: resume kept the killed commit on its original worker'
}

setup_kills() {
    begin_case setup
    local dir=/tmp/setup/run lsn
    local ww=(--wal-workers 3)
    src -c 'create table ev(id integer not null)' -c 'alter table ev replica identity full' \
        -c 'insert into ev values (1), (1)'
    pgcopydb clone --dir "${dir}" > /tmp/setup/clone.log 2>&1 || fail 'plain clone'
    rm "${dir}/snapshot"
    gdb_run stream_create_origin 0 origin-kill \
            pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"
    lsn=$(slot_lsn "${dir}")
    check 'one slot at its creation position' "${S}:t" \
          "$(src -c "select slot_name || ':' || (confirmed_flush_lsn = '${lsn}')::text::char from pg_replication_slots where database = current_database()")"
    check 'origins before resume' '' "$(origins)"
    expect "${BAD_STATE}" 'replication origin not found on target database' missing-origin \
           pgcopydb follow --resume --not-consistent --dir "${dir}" "${ww[@]}"
    check 'refused resume did not recreate an origin' '' "$(origins)"
    expect 0 "Dropping replication slot \"${S}\"" cleanup-origin-kill pgcopydb stream cleanup --dir "${dir}"
    check 'objects left' '||' "$(slots)|$(pubs)|$(origins)"
    echo "PASS [${tc}]"
}

for c in ${CASE:-all}; do
    case "${c}" in
        all) assignment_resume; kills; setup_kills ;;
        assignment) assignment_resume ;;
        kills) kills ;;
        setup) setup_kills ;;
        *) fail "unknown case ${c}" ;;
    esac
done
