#! /bin/bash

# The walsender prints every value with the settings of its own session, and a
# role or database setting changes them.  The raw spool keeps that text, so in
# performance mode receive pins five settings on the replication connection:
# the key text of one row must then stay the same across a reconnect that
# brings other settings.  sqlite mode keeps the connection of 9d8b660, whose
# text does change, and that run is what makes the pin a real rule.

set -euo pipefail

if [[ -n ${PGCOPYDB_TEST_BINARY_DIR:-} ]]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

fail() { echo "FAIL: $*" >&2; exit 1; }
src() { timeout 60s psql -AtqX -v ON_ERROR_STOP=1 -d "${PGCOPYDB_SOURCE_PGURI}" -c "$1"; }
tgt() { timeout 60s psql -AtqX -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" -c "$1"; }

receive_pid=''

cleanup() {
    local status=$?
    trap - EXIT
    test -z "${receive_pid}" || kill -KILL -- "-${receive_pid}" 2>/dev/null || true
    if test "${status}" -ne 0; then
        for log in "${TMPDIR:-/tmp}"/*.log; do
            test ! -f "${log}" || { echo "==> ${log}"; tail -n 40 "${log}"; }
        done
    fi
    exit "${status}"
}
trap cleanup EXIT

# until_true <seconds> <what> <command...>: the loop re-runs the command, and
# the caller expanded every argument once, so the command has to read the
# state again itself.  A comparison of expanded words cannot, and the wait
# would report the deadline instead of the condition, so it is refused here.
until_true() {
    local deadline=$((SECONDS + $1)) what=$2 op=''
    shift 2
    case $1 in test | '[') op=${3-} ;; esac
    case ${op} in
        = | == | != | -eq | -ne | -lt | -le | -gt | -ge)
            fail "until_true got a frozen comparison: $*" ;;
    esac
    until "$@"; do
        test "${SECONDS}" -lt "${deadline}" || fail "${what}"
        sleep 1
    done
}

lsn() { echo $(((16#${1%/*} << 32) + 16#${1#*/})); }

written_past() {
    local w
    w=$(timeout 15s pgcopydb stream sentinel get --write-lsn) || return 1
    test "$(lsn "${w}")" -ge "$(lsn "$1")"
}

walsender() { src "select coalesce(active_pid, 0) from pg_replication_slots where slot_name = 'pgcopydb'"; }
other_walsender() { local p; p=$(walsender); [[ ${p} =~ ^[1-9][0-9]*$ && ${p} != "$1" ]]; }

# receive <tag>: stream receive in its own session group, in the background
receive() {
    setsid pgcopydb stream receive --resume --notice > "${TMPDIR}/$1.log" 2>&1 &
    receive_pid=$!
}

# wait_receive <tag> <seconds>: the background receive must exit 0
wait_receive() {
    local deadline=$((SECONDS + $2)) rc=0
    while kill -0 "${receive_pid}" 2>/dev/null; do
        test "${SECONDS}" -lt "${deadline}" || fail "$1: receive did not exit within $2 s"
        sleep 0.2
    done
    wait "${receive_pid}" || rc=$?
    receive_pid=''
    test "${rc}" = 0 || fail "$1: receive exited ${rc}"
}

# distinct <file> <pattern>: the distinct quoted values that match, with their
# counts, one per line
distinct() { grep -o "'[^']*'" "$1" | grep -E "$2" | sort | uniq -c || true; }

# check_pin <mode> <column> <distinct values>: one text in performance mode,
# and more than one in sqlite mode, which is what makes the pin a rule
check_pin() {
    local lines
    lines=$(wc -l <<<"$3")
    if test "$1" = performance; then
        test "${lines}" = 1 || fail "performance: the $2 key text changed across the reconnect"
    else
        test "${lines}" -ge 2 || fail "sqlite: the $2 key text did not change across the reconnect"
    fi
}

# run_case <mode>: one row written before a reconnect and changed after it,
# and the key text that stdout apply prints for both changes
run_case() {
    local mode=$1 ins endpos sender ts b
    TMPDIR=$(mktemp -d "/tmp/pgcopydb-spool-settings-${mode}.XXXXXX")
    export TMPDIR XDG_DATA_HOME="${TMPDIR}/cdc" PGCOPYDB_FOLLOW_MODE="${mode}"
    echo "=== ${mode}"

    src "alter database $(src 'select current_database()') reset timezone"
    src "alter database $(src 'select current_database()') reset bytea_output"
    src "alter role $(src 'select current_user') reset timezone"
    src "alter role $(src 'select current_user') reset bytea_output"
    # the clone of the next case restores the schema again, so what the case
    # before left on the target has to go: the table in pre-data, and the
    # publication that stream setup created on the source in post-data
    tgt 'drop table if exists s'
    tgt 'drop publication if exists pgcopydb'
    src 'drop table if exists s'
    src 'create table s (ts timestamptz, b bytea, v integer, primary key (ts, b))'

    pgcopydb snapshot --follow > "${TMPDIR}/snapshot.out" 2> "${TMPDIR}/snapshot.log" &
    local snapshot_pid=$!
    until_true 60 'snapshot --follow printed no snapshot' test -s "${TMPDIR}/snapshot.out"
    pgcopydb stream setup > "${TMPDIR}/setup.log" 2>&1
    pgcopydb clone > "${TMPDIR}/clone.log" 2>&1
    kill -TERM "${snapshot_pid}"
    wait "${snapshot_pid}"

    # the INSERT is decoded and stored with the settings the source starts with
    src "insert into s values ('2026-03-04 05:06:07+00', '\\x0102', 1)"
    ins=$(src 'select pg_current_wal_insert_lsn()')
    receive insert
    until_true 120 "receive did not write past the INSERT at ${ins}" written_past "${ins}"
    kill -TERM "${receive_pid}"
    wait_receive insert 60

    src "alter database $(src 'select current_database()') set timezone = 'America/New_York'"
    src "alter database $(src 'select current_database()') set bytea_output = 'escape'"
    src "alter role $(src 'select current_user') set timezone = 'America/New_York'"
    src "alter role $(src 'select current_user') set bytea_output = 'escape'"

    # vacuity: a session that starts now takes the changed settings
    test "$(src 'show timezone')|$(src 'show bytea_output')" = 'America/New_York|escape' ||
        fail "a fresh source session shows $(src 'show timezone') and $(src 'show bytea_output')"

    # the UPDATE is decoded by a walsender that the reconnect started
    receive update
    until_true 120 'no walsender for the second receive' other_walsender 0
    sender=$(walsender)
    src "select pg_terminate_backend(${sender})" > /dev/null
    until_true 120 "receive did not reconnect after walsender ${sender} ended" \
               other_walsender "${sender}"
    src 'update s set v = 2'
    endpos=$(src 'select pg_current_wal_insert_lsn()')
    pgcopydb stream sentinel set endpos "${endpos}"
    wait_receive update 180

    timeout -s KILL 60 pgcopydb stream apply --target - \
        > "${TMPDIR}/apply.sql" 2> "${TMPDIR}/apply.log"
    grep '^EXECUTE ' "${TMPDIR}/apply.sql" > "${TMPDIR}/execute.sql" ||
        fail "${mode}: stdout apply printed no EXECUTE line"
    cat "${TMPDIR}/execute.sql"

    ts=$(distinct "${TMPDIR}/execute.sql" "^'2026-03-0")
    b=$(distinct "${TMPDIR}/execute.sql" "^'[\\]")
    printf '%s: timestamptz key text:\n%s\n%s: bytea key text:\n%s\n' "${mode}" "${ts}" "${mode}" "${b}"

    # vacuity: both key columns reach the EXECUTE lines, for the INSERT and
    # for the UPDATE, whatever their text is
    for v in "${ts}" "${b}"; do
        test -n "${v}" || fail "${mode}: a key column is missing from the EXECUTE lines"
        test "$(awk '{ n += $1 } END { print n + 0 }' <<<"${v}")" -ge 2 ||
            fail "${mode}: a key value is printed fewer than two times"
    done

    check_pin "${mode}" timestamptz "${ts}"
    check_pin "${mode}" bytea "${b}"

    pgcopydb stream cleanup > "${TMPDIR}/cleanup.log" 2>&1
    echo "PASS [${mode}]"
}

run_parallel() {
    local worker sender seq2 end want got start flush
    local label=parallel
    TMPDIR=$(mktemp -d /tmp/spool-settings-parallel.XXXXXX)
    export TMPDIR PGCOPYDB_FOLLOW_MODE=performance
    export XDG_DATA_HOME="${TMPDIR}/cdc"
    local dir="${TMPDIR}/db" file="${TMPDIR}/assignments"
    src 'create database g16_spool_settings'
    tgt 'create database g16_spool_settings'
    export PGCOPYDB_SOURCE_PGURI="${PGCOPYDB_SOURCE_PGURI%/*}/g16_spool_settings"
    export PGCOPYDB_TARGET_PGURI="${PGCOPYDB_TARGET_PGURI%/*}/g16_spool_settings"
    src "alter role current_user set timezone='UTC'"
    src "alter role current_user set bytea_output='hex'"
    src 'create table s(ts timestamptz, b bytea, v integer, primary key(ts,b))'
    # A bytea identity serializes the table. The timestamp-only identity tests row-key dispatch.
    src 'create table witness(ts timestamptz primary key, v integer)'
    src 'create table duplicates(v integer); alter table duplicates replica identity full;
         insert into duplicates values (7)'
    setsid pgcopydb clone --follow --verbose --wal-workers 2 --dir "${dir}" >"${TMPDIR}/parallel.log" 2>&1 &
    receive_pid=$!
    until_true 90 'parallel dispatcher did not start' grep -q 'Started single-slot dispatch process' "${TMPDIR}/parallel.log"
    worker=$(pgrep -f '^pgcopydb: follow apply 0( |$)') || fail 'missing first apply worker'
    kill -STOP "${worker}"
    is_stopped() { [[ $(ps -o stat= -p "${worker}") == *T* ]]; }
    until_true 5 'first apply worker did not stop' is_stopped
    src "begin; insert into s values ('2026-03-04 05:06:07+00','\\x0102',1);
         insert into witness select ts,v from s; commit"
    assigned_bytes() {
        local segments=("${dir}"/cdc/*.asg)
        [[ -f ${segments[0]} ]] && cat "${segments[@]}" >"${file}" && [[ $(wc -c < "${file}") -ge $1 ]]
    }
    until_true 60 'first insert was not assigned' assigned_bytes 27
    [[ $(od -An -tu1 -j 16 -N 1 "${file}" | xargs) == 0 && $(tgt 'select count(*) from s') == 0 ]] ||
        fail 'paused worker did not own the unapplied insert'

    src "alter database g16_spool_settings set timezone='America/New_York'"
    src "alter database g16_spool_settings set bytea_output='escape'"
    src "alter role current_user set timezone='America/New_York'"
    src "alter role current_user set bytea_output='escape'"
    [[ $(src 'show timezone') == 'America/New_York' && $(src 'show bytea_output') == escape ]] ||
        fail 'new source connections did not inherit the alternate key formats'
    sender=$(walsender)
    [[ ${sender} =~ ^[1-9][0-9]*$ ]] || fail 'no original walsender'
    src "select pg_terminate_backend(${sender})" >/dev/null
    until_true 60 'walsender did not reconnect under the new defaults' other_walsender "${sender}"
    src 'update witness set v=2'
    until_true 60 'timestamp-key update was not assigned' assigned_bytes 54
    src 'update s set v=2'
    until_true 60 'composite-key update was not assigned' assigned_bytes 81
    grep -qF 'Target relation "public"."witness" is keyed' "${TMPDIR}/parallel.log" ||
        fail 'timestamp-only witness did not use row keys'
    seq2=$(od -An -tu1 -j 43 -N 1 "${file}" | xargs)
    [[ ${seq2} == 0 || ${seq2} == 1 ]] || fail 'invalid second worker assignment'
    timeout 30s pgcopydb stream apply --target - --dir "${dir}" \
        >"${TMPDIR}/parallel.sql" 2>"${TMPDIR}/printer.log"
    grep '^EXECUTE ' "${TMPDIR}/parallel.sql" >"${TMPDIR}/parallel-params.sql" || fail 'missing decoded key values'
    cat "${TMPDIR}/parallel-params.sql"
    echo "INSERT worker 0, timestamp-key UPDATE worker ${seq2}"
    if [[ ${seq2} == 1 ]]; then
        # If the key changed, the peer can run the UPDATE before worker zero's INSERT.
        local floor
        floor=$(tgt "select pg_replication_origin_progress('pgcopydb',true)")
        peer_ahead() {
            [[ $(tgt "select pg_replication_origin_progress('pgcopydb_w1',true) > '${floor}'::pg_lsn") == t ]]
        }
        until_true 30 'second worker did not apply before the paused insert' peer_ahead
    fi
    kill -CONT "${worker}"
    # Keep this insert outside the three transactions used to test key assignment.
    src 'insert into duplicates values (7)'
    end=$(src 'select pg_current_wal_flush_lsn()')
    pgcopydb stream sentinel set endpos --dir "${dir}" "${end}"
    wait_receive "${label}" 120
    want=$(src "select extract(epoch from ts),encode(b,'hex'),s.v,witness.v from s join witness using(ts)")
    got=$(tgt "select extract(epoch from ts),encode(b,'hex'),s.v,witness.v from s join witness using(ts)")
    [[ -n ${want} && ${want} == "${got}" ]] || fail 'paused-worker replay differs after reconnect'
    grep -qF 'Target relation "public"."duplicates" is keyless' "${TMPDIR}/parallel.log" ||
        fail 'duplicate rows did not use keyless dispatch'
    # The checksum workers serialize values as text. Give both databases the same formats.
    PGOPTIONS='-c TimeZone=UTC -c bytea_output=hex' pgcopydb compare data --dir "${TMPDIR}/compare" \
        >"${TMPDIR}/compare.log" 2>&1
    want=$(src "select string_agg(v::text, ',' order by v) from duplicates")
    got=$(tgt "select string_agg(v::text, ',' order by v) from duplicates")
    [[ ${want} == '7,7' && ${got} == "${want}" ]] || fail "keyless rows after reconnect: source [${want}], target [${got}]"
    want="pgcopydb=${end},pgcopydb_w1=${end}"
    got=$(tgt "select string_agg(roname || '=' || pg_replication_origin_progress(roname, true),
                                ',' order by roname collate \"C\")
               from pg_replication_origin where roname in ('pgcopydb', 'pgcopydb_w1')")
    [[ ${got} == "${want}" ]] || fail "final origins after reconnect: expected [${want}], got [${got}]"
    start=$(pgcopydb stream sentinel get --startpos --dir "${dir}")
    flush=$(pgcopydb stream sentinel get --flush-lsn --dir "${dir}")
    slot_inactive() { [[ $(walsender) == 0 ]]; }
    until_true 30 'source slot remained active after reconnect' slot_inactive
    got=$(src "select confirmed_flush_lsn from pg_replication_slots
               where slot_name='pgcopydb' and database=current_database() and plugin='pgoutput'
                 and not active and confirmed_flush_lsn between '${start}'::pg_lsn and '${flush}'::pg_lsn")
    [[ -n ${got} ]] || fail "source slot confirmation outside [${start},${flush}] after reconnect"
    echo "Reconnect settled with keyless rows [7,7], origins [${want}], and inactive slot ${got} in [${start},${flush}]"
    pgcopydb stream cleanup --dir "${dir}"
    echo 'PASS: paused-worker replay after reconnect'
}

pgcopydb ping

for c in ${CASE:-all}; do
    case "${c}" in
        all) (run_parallel); run_case sqlite; run_case performance ;;
        parallel) run_parallel ;;
        sqlite|performance) run_case "${c}" ;;
        *) fail "unknown case ${c}" ;;
    esac
done
