#! /bin/bash

set -euo pipefail

# Performance follow keeps one source slot and publication at every worker
# count, with one target origin per worker. Setup, cleanup, convergence and
# process shutdown cover the single-slot route above one worker.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}
BAD_ARGS=1
SOURCE=6
BAD_STATE=3
INTERNAL=12

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }

# the user's publications, two of them near misses of the names of pgcopydb
USER_PUBS="'userpub', 'pgcopydb_tables', 'pgcopydb_t9x'"

# target_publications label want: post-data restored the user's publications,
# want lists them as name=tables, and none of the publications of pgcopydb
target_publications() {
    check "$1 target publications of pgcopydb" 0 \
          "$(sql "${TGT}" -c "select count(*) from pg_publication where pubname ~ '^pgcopydb(_t[0-9]+)?$'")"
    check "$1 target user publications" "$2" \
          "$(sql "${TGT}" -c "select string_agg(pubname || '=' || tabs, ' ' order by pubname collate \"C\") from (select p.pubname, coalesce(string_agg(t.schemaname || '.' || t.tablename, ',' order by t.tablename), '') as tabs from pg_publication p left join pg_publication_tables t on t.pubname = p.pubname where p.pubname !~ '^pgcopydb(_t[0-9]+)?$' group by p.pubname) x")"
}

reset_target() {
    sql "${TGT}" > /dev/null <<'SQL'
drop schema if exists ww cascade;
select format('drop publication %I', pubname) from pg_publication
\gexec
SQL
}
repeat() { printf "%${2}s" '' | tr ' ' "$1"; }

# pgrep exits 1 when nothing matches, and 2 or more when it failed to look
no_pgcopydb() {
    local rc=0
    pgrep -a -x pgcopydb || rc=$?
    if [ "${rc}" -ne 1 ]; then
        echo "FAIL: pgcopydb processes are left after $1, pgrep exit ${rc}" >&2
        exit 1
    fi
}

# the walsender of a stopped worker lets go of its slot a little later
wait_slots_inactive() {
    for _ in $(seq 60); do
        [ "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots where active')" -eq 0 ] && return
        sleep 0.5
    done
    echo "FAIL: replication slots still active" >&2
    exit 1
}

pgcopydb ping

if [[ ${CASE:-all} == all || ${CASE:-all} == bootstrap ]]; then
    # shellcheck source=bootstrap.sh
    source "$(dirname "$0")/bootstrap.sh"
    test_bootstrap_prefetch
    if [[ ${CASE:-all} == bootstrap ]]; then exit 0; fi
fi

#
# usage
#
n=0

# expect code "message" log command...: exits with code and logs the message
expect() {
    local want=$1 msg=$2 log=$3 rc=0
    shift 3
    "$@" > "${log}" 2>&1 || rc=$?
    if [ "${rc}" -ne "${want}" ] || ! grep -qF -- "${msg}" "${log}"; then
        cat "${log}"
        echo "FAIL: want exit ${want} and \"${msg}\", got exit ${rc}: $*" >&2
        exit 1
    fi
    echo "OK exit ${rc}: $*"
}

# usage code "message" command...: expect, each case in a fresh --dir
usage() {
    local want=$1 msg=$2
    shift 2
    n=$((n + 1))
    expect "${want}" "${msg}" "/tmp/usage-${n}.log" "$@" --dir "/tmp/usage-${n}"
}

refuse() { usage "${BAD_ARGS}" "$@"; }

if [[ ${CASE:-all} != restart* ]]; then
for cmd in "clone --follow" follow; do
    # shellcheck disable=SC2086
    {
        refuse 'Failed to parse --wal-workers "0"' pgcopydb ${cmd} --wal-workers 0
        refuse 'Failed to parse --wal-workers "17"' pgcopydb ${cmd} --wal-workers 17
        refuse 'Failed to parse --wal-workers "x"' pgcopydb ${cmd} --wal-workers x
        refuse '"PGCOPYDB_WAL_WORKERS": "17"' env PGCOPYDB_WAL_WORKERS=17 pgcopydb ${cmd}
        refuse '"PGCOPYDB_WAL_WORKERS": "0"' env PGCOPYDB_WAL_WORKERS=0 pgcopydb ${cmd}

        refuse 'requires --plugin pgoutput, found --plugin test_decoding' \
               pgcopydb ${cmd} --wal-workers 2 --plugin test_decoding
        refuse 'requires --plugin pgoutput, found --plugin wal2json' \
               env PGCOPYDB_WAL_WORKERS=2 PGCOPYDB_OUTPUT_PLUGIN=wal2json pgcopydb ${cmd}
        refuse 'not compatible with --publication "mine"' \
               pgcopydb ${cmd} --wal-workers 2 --publication mine
        refuse 'not compatible with --all-databases' \
               pgcopydb ${cmd} --wal-workers 2 --all-databases

        refuse 'slot name of at most 51 bytes' \
               pgcopydb ${cmd} --wal-workers 2 --slot-name "$(repeat s 52)"
        refuse 'origin of at most 59 bytes' \
               pgcopydb ${cmd} --wal-workers 2 --origin "$(repeat o 60)"
        refuse '--slot-name "mig_w1": names ending in _w<digits>' \
               pgcopydb ${cmd} --wal-workers 2 --slot-name mig_w1
        refuse '--slot-name "mig_t16384": names ending in _w<digits>' \
               pgcopydb ${cmd} --wal-workers 2 --slot-name mig_t16384
        refuse '--origin "mig_w12": names ending in _w<digits>' \
               pgcopydb ${cmd} --wal-workers 2 --origin mig_w12
        refuse '--origin "mig_t0": names ending in _w<digits>' \
               pgcopydb ${cmd} --wal-workers 2 --origin mig_t0

        refuse 'Option --follow-mode performance is not compatible with --wal-high-traffic-tables' \
               pgcopydb ${cmd} --wal-workers 2 --wal-high-traffic-tables public.t
        refuse 'Option --follow-mode performance is not compatible with --wal-high-traffic-tables' \
               env PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES=public.t pgcopydb ${cmd}
        refuse 'pgcopydb supports up to 2047 bytes' \
               pgcopydb ${cmd} --wal-workers 2 --wal-high-traffic-tables "$(repeat x 2048)"
        refuse 'pgcopydb only supports 2047 bytes' \
               env PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES="$(repeat x 2048)" pgcopydb ${cmd}

    }
done

refuse 'Option --wal-workers 2 requires --follow' pgcopydb clone --wal-workers 2
refuse 'Option --wal-workers 2 requires --follow' \
       env PGCOPYDB_WAL_WORKERS=2 pgcopydb clone

# nothing above may have changed the databases
check 'slots after usage cases' 0 "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots')"
check 'publications after usage cases' 0 "$(sql "${SRC}" -c 'select count(*) from pg_publication')"

#
# one WAL worker: today's slot, origin and publication names
#
sql "${SRC}" <<'EOF'
create schema ww;
create table ww.a(id integer primary key, v text);
create table ww.b(id integer primary key, n bigint);
insert into ww.a select i, md5(i::text) from generate_series(1, 1000) i;
insert into ww.b select i, i * 2 from generate_series(1, 1000) i;
create publication userpub for table ww.a;
create publication pgcopydb_tables for table ww.b;
EOF

run() {
    local label=$1 dir=/tmp/run-$1 log=/tmp/run-$1.log pid rc=124
    shift

    "$@" --dir "${dir}" > "${log}" 2>&1 &
    pid=$!

    for _ in $(seq 240); do
        grep -q 'Applying CDC changes' "${log}" && break
        kill -0 "${pid}" 2> /dev/null || break
        sleep 0.5
    done
    if ! grep -q 'Applying CDC changes' "${log}"; then
        cat "${log}"
        echo "FAIL ${label}: apply did not start" >&2
        exit 1
    fi

    sql "${SRC}" -c "insert into ww.a select m + i, '${label}' from (select max(id) m from ww.a) x, generate_series(1, 100) i" \
                 -c "update ww.b set n = n + 1 where id % 3 = 0" \
                 -c "delete from ww.a where id % 10 = 0"

    pgcopydb stream sentinel set endpos --current --dir "${dir}"

    for _ in $(seq 240); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            break
        fi
        sleep 0.5
    done
    if [ "${rc}" -ne 0 ]; then
        kill "${pid}" 2> /dev/null || true
        cat "${log}"
        echo "FAIL ${label}: clone --follow exit ${rc}" >&2
        exit 1
    fi

    pgcopydb compare data --dir "/tmp/compare-${label}"

    if [ -e "${dir}/cdc/w0" ]; then
        echo "FAIL ${label}: one worker created ${dir}/cdc/w0" >&2
        exit 1
    fi

    check "${label} slots" 'pgcopydb:pgoutput' \
          "$(sql "${SRC}" -c "select string_agg(slot_name || ':' || plugin, ',') from pg_replication_slots")"
    check "${label} publications" pgcopydb \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',') from pg_publication where pubname not in (${USER_PUBS})")"
    target_publications "${label}" 'pgcopydb_tables=ww.b userpub=ww.a'
    check "${label} origins" pgcopydb \
          "$(sql "${TGT}" -c "select string_agg(roname, ',') from pg_replication_origin")"

    # only clone and follow validate the worker options
    expect 0 'Removing schema pgcopydb' "/tmp/run-${label}-cleanup.log" \
           env PGCOPYDB_WAL_WORKERS=2 PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES=a.b,c.d,e.f \
           pgcopydb stream cleanup --dir "${dir}"

    # the catalog of a one-worker run says there are no worker objects
    if grep -qE 'Dropping (replication slots|replication origins|publications) matching' \
            "/tmp/run-${label}-cleanup.log"; then
        cat "/tmp/run-${label}-cleanup.log"
        echo "FAIL ${label}: one-worker cleanup swept WAL worker names" >&2
        exit 1
    fi

    check "${label} objects left after cleanup" '0 0 0' \
          "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots') $(sql "${SRC}" -c "select count(*) from pg_publication where pubname not in (${USER_PUBS})") $(sql "${TGT}" -c 'select count(*) from pg_replication_origin')"

    echo "OK run ${label}"
}

reset_target
run env env PGCOPYDB_WAL_WORKERS=1 pgcopydb clone --follow

# the option wins over the environment; -vv logs the SQL of the publication
reset_target
run option env PGCOPYDB_WAL_WORKERS=16 pgcopydb clone --follow --wal-workers 1 -vv

# the single publication keeps today's SQL text, byte for byte
for stmt in "SELECT schemaname, tablename FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema', 'pgcopydb') ORDER BY schemaname, tablename;" \
            'CREATE PUBLICATION "pgcopydb" FOR TABLE "ww"."a", "ww"."b";'; do
    if ! grep -qF -- "${stmt}" /tmp/run-option.log; then
        echo "FAIL one-worker publication SQL not logged: ${stmt}" >&2
        exit 1
    fi
done
echo "OK one-worker publication SQL"

# post-data fails once on the userpub of the target, and its resume runs every
# user publication entry again; the PUBLICATION TABLE entry of pgcopydb for a
# table dropped from the source before the resume stays skipped
sql "${SRC}" -c 'create table ww.gone(id integer primary key)'
reset_target
sql "${TGT}" -c 'create publication userpub'
expect "${INTERNAL}" 'publication "userpub" already exists' /tmp/run-gone-first.log \
       pgcopydb clone --follow --dir /tmp/run-gone
no_pgcopydb 'a failed post-data'
wait_slots_inactive
sql "${SRC}" -c 'drop table ww.gone'
sql "${TGT}" -c 'drop publication userpub, pgcopydb_tables'
run gone pgcopydb clone --follow --resume --not-consistent

# snapshot --follow sets up one worker, whatever its environment says
env PGCOPYDB_WAL_WORKERS=2 PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES=ww.a \
    pgcopydb snapshot --follow --plugin pgoutput --dir /tmp/snapshot \
    > /tmp/snapshot.out 2> /tmp/snapshot.log &
snapshot_pid=$!
for _ in $(seq 120); do
    test -s /tmp/snapshot.out && break
    kill -0 "${snapshot_pid}" 2> /dev/null || break
    sleep 0.5
done
if ! test -s /tmp/snapshot.out; then
    cat /tmp/snapshot.log
    echo "FAIL: snapshot --follow printed no snapshot" >&2
    exit 1
fi
check 'snapshot --follow slots' 'pgcopydb:pgoutput' \
      "$(sql "${SRC}" -c "select string_agg(slot_name || ':' || plugin, ',') from pg_replication_slots")"
check 'snapshot --follow publications' pgcopydb \
      "$(sql "${SRC}" -c "select string_agg(pubname, ',') from pg_publication where pubname not in (${USER_PUBS})")"
kill -TERM "${snapshot_pid}"
wait "${snapshot_pid}"
wait_slots_inactive
sql "${SRC}" -c "select pg_drop_replication_slot('pgcopydb')" \
             -c 'drop publication pgcopydb' > /dev/null
fi

#
# Three workers share one source slot and one publication.
S=pgcopydb

sql "${SRC}" <<'SQL'
drop publication if exists userpub;
drop publication if exists pgcopydb_tables;
drop schema if exists ww cascade;
create schema ww;
create table ww.p(id integer, v text) partition by range (id);
create table ww.p1 partition of ww.p for values from (0) to (1000);
create table ww.p2 partition of ww.p for values from (1000) to (2000);
create table ww.ip(id integer primary key, v text);
create table ww.ic() inherits (ww.ip);
alter table ww.ic add primary key (id);
create table ww.k(v text);
insert into ww.p select i, 'p' from generate_series(700, 1299) i;
insert into ww.ip select i, 'ip' from generate_series(1, 200) i;
insert into ww.ic select i, 'ic' from generate_series(1001, 1700) i;
insert into ww.k select 'k' from generate_series(1, 10);
SQL

lite() { sqlite3 -readonly -init /dev/null -batch -noheader "$1" "$2"; }

slot_lsn() {
    lite "$1/schema/source.db" "select printf('%X/%X', lsn >> 32, lsn & 4294967295) from replication_slot"
}

running() {
    local count=${1:-3}
    [ "$(pgrep -c -f '^pgcopydb: follow receive( |$)' || true)" -eq 1 ] &&
        [ "$(pgrep -c -f '^pgcopydb: follow dispatch( |$)' || true)" -eq 1 ] &&
        [ "$(pgrep -c -f '^pgcopydb: follow apply [0-9]+( |$)' || true)" -eq "${count}" ]
}

# wait_exit: rc is the exit status of the run within 30 s, 124 while it runs
wait_exit() {
    rc=124
    for _ in $(seq "${1:-60}"); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            return
        fi
        sleep 0.5
    done
}

# settled what: no pgcopydb process is left within 15 s
settled() {
    for _ in $(seq 30); do
        pgrep -x pgcopydb > /dev/null || break
        sleep 0.5
    done
    no_pgcopydb "$1"
}

# Start and interrupt a live single-slot run. Standalone follow waits for apply
# to be enabled, while clone enables it after post-data.
workers() {
    local sig=$1 dir=$2 log=$3 pid rc supervisor='' apply=false
    shift 3
    "$@" > "${log}" 2>&1 &
    pid=$!
    for _ in $(seq 240); do
        kill -0 "${pid}" 2> /dev/null || break
        if running "${WAL_WORKER_COUNT:-3}"; then
            supervisor=$(pgrep -P "${pid}" -f '^pgcopydb: follow$' || true)
            supervisor=${supervisor:-${pid}}
            break
        fi
        if ! ${apply} && [ "$2" = follow ] &&
           pgrep -f '^pgcopydb: follow receive( |$)' > /dev/null; then
            pgcopydb stream sentinel set apply --dir "${dir}" >> "${log}" 2>&1
            apply=true
        fi
        sleep 0.5
    done
    if [ -z "${supervisor}" ]; then
        kill "${pid}" 2> /dev/null || true
        cat "${log}"
        echo "FAIL: the single-slot processes did not start: $*" >&2
        exit 1
    fi
    kill "-${sig}" "${supervisor}"
    wait_exit
    if [ "${rc}" -eq 0 ] || [ "${rc}" -eq 124 ] ||
       ! grep -qF 'Single-slot follow was asked to stop' "${log}"; then
        cat "${log}"
        echo "FAIL: SIG${sig} did not stop single-slot follow with an error, exit ${rc}: $*" >&2
        exit 1
    fi
    settled "a SIG${sig} to $*"
    wait_slots_inactive
}

# The accepted length limits must reach real setup at the largest worker count.
if [[ ${CASE:-all} != restart* ]]; then
limit_slot=$(repeat s 51)
limit_origin=$(repeat o 59)
WAL_WORKER_COUNT=16 workers TERM /tmp/setup-limit /tmp/setup-limit.log \
    pgcopydb follow --dir /tmp/setup-limit --wal-workers 16 \
    --slot-name "${limit_slot}" --origin "${limit_origin}"
check 'longest accepted slot name' "${limit_slot}" \
      "$(sql "${SRC}" -c 'select slot_name from pg_replication_slots')"
check 'longest accepted worker origin' "${limit_origin}_w15" \
      "$(sql "${TGT}" -c "select roname from pg_replication_origin where roname = '${limit_origin}_w15'")"
expect 0 "Dropping replication slot \"${limit_slot}\"" /tmp/setup-limit-cleanup.log \
       pgcopydb stream cleanup --dir /tmp/setup-limit --slot-name "${limit_slot}" --origin "${limit_origin}"
fi

check_setup() {
    local dir=$1 lsn
    lsn=$(slot_lsn "${dir}")
    test -n "${lsn}"
    check "${dir} slots" "${S}:pgoutput:t" \
          "$(sql "${SRC}" -c "select string_agg(slot_name || ':' || plugin || ':' || (confirmed_flush_lsn >= '${lsn}')::text::char, ',') from pg_replication_slots where slot_name not in ('${S}_w1', '${S}_wx', '${S}x_w1')")"
    check "${dir} publications" "${S}" \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',') from pg_publication where pubname not in ('${S}_t1', '${S}_t1x')")"
    check "${dir} published tables" 'ww.ic,ww.ip,ww.k,ww.p1,ww.p2' \
          "$(sql "${SRC}" -c "select string_agg(schemaname || '.' || tablename, ',' order by tablename collate \"C\") from pg_publication_tables where pubname = '${S}'")"
    check "${dir} origins at ${lsn}" "${S}:t,${S}_w1:t,${S}_w2:t" \
          "$(sql "${TGT}" -c "select string_agg(roname || ':' || (pg_replication_origin_progress(roname, true) = '${lsn}')::text::char, ',' order by roname collate \"C\") from pg_replication_origin where roname <> '${S}_w'")"
    check "${dir} setup tag" '3|performance' \
          "$(lite "${dir}/schema/source.db" 'select workers, high_traffic from wal_worker_setup where id = 1')"
    check "${dir} static table assignments" 0 \
          "$(lite "${dir}/schema/source.db" 'select count(*) from wal_worker_table')"
}

cleanup() {
    expect 0 "Dropping replication slot \"${S}\"" "$1-cleanup.log" pgcopydb stream cleanup --dir "$1"
    check "$1 slots after cleanup" "${S}_w1,${S}_wx,${S}x_w1" \
          "$(sql "${SRC}" -c "select string_agg(slot_name, ',' order by slot_name collate \"C\") from pg_replication_slots")"
    check "$1 publications after cleanup" "${S}_t1,${S}_t1x" \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',' order by pubname collate \"C\") from pg_publication")"
    check "$1 origins after cleanup" "${S}_w" \
          "$(sql "${TGT}" -c "select string_agg(roname, ',') from pg_replication_origin")"
}

if [[ ${CASE:-all} != restart* ]]; then
    workers QUIT /tmp/setup-1 /tmp/setup-1.log pgcopydb follow --dir /tmp/setup-1 --wal-workers 3
    check_setup /tmp/setup-1
    check 'source slot count before decoys' 1 "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots')"
    check 'source publication count before decoys' 1 "$(sql "${SRC}" -c 'select count(*) from pg_publication')"
fi

# Include exact worker names to catch a cleanup that takes the SQLite route.
sql "${SRC}" -c "select pg_create_logical_replication_slot('${S}_w1', 'pgoutput')" \
             -c "select pg_create_logical_replication_slot('${S}_wx', 'pgoutput')" \
             -c "select pg_create_logical_replication_slot('${S}x_w1', 'pgoutput')" \
             -c "create publication ${S}_t1" -c "create publication ${S}_t1x" > /dev/null
sql "${TGT}" -c "select pg_replication_origin_create('${S}_w')" > /dev/null
if [[ ${CASE:-all} != restart* ]]; then
cleanup /tmp/setup-1

workers TERM /tmp/setup-3 /tmp/setup-3.log pgcopydb follow --dir /tmp/setup-3 --wal-workers 3
check_setup /tmp/setup-3
for count in 1 2; do
    expect "${BAD_STATE}" "expected a performance setup with ${count} WAL workers, found 3" \
           "/tmp/setup-3-workers-${count}.log" \
           pgcopydb clone --follow --resume --dir /tmp/setup-3 --wal-workers "${count}"
done

workers TERM /tmp/setup-3 /tmp/setup-3-same.log \
    pgcopydb follow --resume --not-consistent --dir /tmp/setup-3 --wal-workers 3
grep -qF "Re-using replication slot \"${S}\"" /tmp/setup-3-same.log

sql "${SRC}" -c "select pg_drop_replication_slot('${S}')" > /dev/null
expect "${BAD_STATE}" "Replication slot \"${S}\" does not exist" /tmp/setup-3-slot.log \
       pgcopydb clone --follow --resume --dir /tmp/setup-3 --wal-workers 3
check 'slot never created on resume' 0 \
      "$(sql "${SRC}" -c "select count(*) from pg_replication_slots where slot_name = '${S}'")"
cleanup /tmp/setup-3
fi

# A restart of a performance run uses the saved topology, even when the next
# run requests SQLite workers. The missing table stops the new run before it
# creates a replacement slot, publication or origin.
restart_topology() {
    local restart_dir=/tmp/performance-restart
    reset_target
    sql "${TGT}" -c "select pg_replication_origin_create('${S}_w2')" \
                 -c "select pg_replication_origin_create('${S}_neworigin')" > /dev/null
    WAL_WORKER_COUNT=2 workers TERM "${restart_dir}" "${restart_dir}-first.log" \
        pgcopydb clone --follow --follow-mode performance --wal-workers 2 --dir "${restart_dir}"
    check 'restart seed has a real two-worker tag' '2|performance' \
          "$(lite "${restart_dir}/schema/source.db" 'select workers, high_traffic from wal_worker_setup where id=1')"
    check 'restart seed slots' "${S},${S}_w1,${S}_wx,${S}x_w1" \
          "$(sql "${SRC}" -c "select string_agg(slot_name, ',' order by slot_name collate \"C\") from pg_replication_slots")"
    check 'restart seed publications' "${S},${S}_t1,${S}_t1x" \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',' order by pubname collate \"C\") from pg_publication")"
    check 'restart seed origins' "${S},${S}_neworigin,${S}_w,${S}_w1,${S}_w2" \
          "$(sql "${TGT}" -c "select string_agg(roname, ',' order by roname collate \"C\") from pg_replication_origin")"

    expect "${SOURCE}" 'entry "ww.restart_missing" matches 0 published tables' "${restart_dir}-restart.log" \
           timeout 120s pgcopydb clone --follow --restart --follow-mode sqlite --wal-workers 3 \
           --slot-name "${S}_replacement" --origin "${S}_neworigin" \
           --wal-high-traffic-tables ww.restart_missing --dir "${restart_dir}"
    check 'restart keeps only the decoy slots' "${S}_w1,${S}_wx,${S}x_w1" \
          "$(sql "${SRC}" -c "select string_agg(slot_name, ',' order by slot_name collate \"C\") from pg_replication_slots")"
    check 'restart keeps only the decoy publications' "${S}_t1,${S}_t1x" \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',' order by pubname collate \"C\") from pg_publication")"
    check 'restart drops both owned origins' "${S}_neworigin,${S}_w,${S}_w2" \
          "$(sql "${TGT}" -c "select string_agg(roname, ',' order by roname collate \"C\") from pg_replication_origin")"
    no_pgcopydb 'a failed new setup after restart'
    reset_target
}

restart_seed() {
    local dir=$1 slot=$2 origin=$3
    reset_target
    WAL_WORKER_COUNT=2 workers TERM "${dir}" "${dir}-seed.log" \
        pgcopydb clone --follow --wal-workers 2 --dir "${dir}" --slot-name "${slot}" --origin "${origin}"
}

create_reused_objects() {
    local slot=$1 origin=$2
    sql "${SRC}" -c "select pg_create_logical_replication_slot('${slot}', 'pgoutput')" \
                 -c "create publication ${slot} for table ww.ip" > /dev/null
    sql "${TGT}" -c "select pg_replication_origin_create('${origin}'), pg_replication_origin_create('${origin}_w1')" \
                 -c "select pg_replication_origin_advance('${origin}', '1/100'), pg_replication_origin_advance('${origin}_w1', '1/200')" > /dev/null
}

reused_objects() {
    local slot=$1 origin=$2
    sql "${SRC}" -c "select slot_name, confirmed_flush_lsn from pg_replication_slots where slot_name = '${slot}'" \
                 -c "select pubname, oid from pg_publication where pubname = '${slot}'"
    sql "${TGT}" -c "select roname, roident, pg_replication_origin_progress(roname, false) from pg_replication_origin where roname in ('${origin}', '${origin}_w1') order by roname"
}

drop_reused_objects() {
    local slot=$1 origin=$2
    sql "${SRC}" -c "select pg_drop_replication_slot('${slot}')" \
                 -c "drop publication ${slot}" > /dev/null
    sql "${TGT}" -c "select pg_replication_origin_drop('${origin}'), pg_replication_origin_drop('${origin}_w1')" > /dev/null
    reset_target
}

restart_reuse() {
    local dir=/tmp/restart-reuse slot=restart_reuse origin=restart_reuse_origin before
    restart_seed "${dir}" "${slot}" "${origin}"
    expect 0 "Dropping replication slot \"${slot}\"" "${dir}-cleanup.log" \
        pgcopydb stream cleanup --dir "${dir}" --slot-name "${slot}" --origin "${origin}"
    check 'explicit cleanup removed the slot and publication' '0 0' \
          "$(sql "${SRC}" -c "select count(*) from pg_replication_slots where slot_name = '${slot}'") $(sql "${SRC}" -c "select count(*) from pg_publication where pubname = '${slot}'")"
    check 'explicit cleanup removed both origins' 0 \
          "$(sql "${TGT}" -c "select count(*) from pg_replication_origin where roname in ('${origin}', '${origin}_w1')")"

    create_reused_objects "${slot}" "${origin}"
    before=$(reused_objects "${slot}" "${origin}")
    check 'all old names have new owners' 4 "$(wc -l <<< "${before}" | tr -d ' ')"

    expect "${SOURCE}" 'entry "ww.restart_missing" matches 0 published tables' "${dir}-restart.log" \
        timeout 120s pgcopydb clone --follow --restart --follow-mode sqlite --wal-workers 3 \
        --dir "${dir}" --slot-name "${slot}_next" --origin "${origin}_next" \
        --wal-high-traffic-tables ww.restart_missing
    check 'restart kept the new owners of the old names' "${before}" "$(reused_objects "${slot}" "${origin}")"
    no_pgcopydb 'a restart after explicit cleanup'
    drop_reused_objects "${slot}" "${origin}"
}

restart_hold() {
    local uri=$1 path=$2
    shift 2
    mkfifo "${path}-hold"
    sql "${uri}" < "${path}-hold" > "${path}-hold.log" 2>&1 &
    holder=$!
    exec 9> "${path}-hold"
    printf '%s\n' "$@" 'select pg_backend_pid();' '\echo held' >&9
    for _ in $(seq 100); do
        grep -qx held "${path}-hold.log" && return
        kill -0 "${holder}" 2>/dev/null || break
        sleep 0.1
    done
    cat "${path}-hold.log"
    echo 'FAIL: fixture did not acquire its PostgreSQL lock' >&2
    exit 1
}

restart_release() {
    local uri=$1 path=$2 backend
    backend=$(sed -n '/^[0-9][0-9]*$/p' "${path}-hold.log")
    if ! [[ ${backend} =~ ^[0-9]+$ ]]; then
        cat "${path}-hold.log"
        echo 'FAIL: the fixture lock backend was not recorded' >&2
        exit 1
    fi
    printf '%s\n' '\q' >&9
    exec 9>&-
    wait "${holder}"
    holder=''
    for _ in $(seq 100); do
        [ "$(sql "${uri}" -c "select count(*) from pg_stat_activity where pid = ${backend}")" -eq 0 ] && return
        sleep 0.1
    done
    echo 'FAIL: the fixture lock backend did not release its session' >&2
    exit 1
}

restart_hold_cleanup() {
    test -z "${pid}" || kill -TERM "${pid}" 2>/dev/null || true
    exec 9>&-
    test -z "${holder}" || wait "${holder}" 2>/dev/null || true
    test -z "${pid}" || wait "${pid}" 2>/dev/null || true
}

restart_concurrent() (
    local dir=/tmp/restart-concurrent slot=restart_concurrent origin=restart_concurrent_origin
    local pid='' holder='' first_rc=0 waiting=0
    local -a replacement=(clone --follow --restart --follow-mode sqlite --wal-workers 3
                          --dir "${dir}" --wal-high-traffic-tables ww.restart_missing)
    trap restart_hold_cleanup EXIT

    restart_seed "${dir}" "${slot}" "${origin}"
    sql "${SRC}" -c "select pg_create_logical_replication_slot('${slot}_w1', 'pgoutput')" \
                 -c "create publication ${slot}_t1" > /dev/null
    sql "${TGT}" -c "select pg_replication_origin_create('${origin}_w2')" > /dev/null
    echo 'original work directory' > "${dir}/restart-marker"

    # Hold the first restart at its publication drop, before it can replace the directory.
    restart_hold "${SRC}" "${dir}" 'begin;' 'lock table pg_catalog.pg_publication in share mode;'

    timeout -k 3s 60s pgcopydb "${replacement[@]}" --slot-name "${slot}_first" --origin "${origin}_first" \
        9>&- > "${dir}-first.log" 2>&1 &
    pid=$!
    for _ in $(seq 120); do
        waiting=$(sql "${SRC}" -c "select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query = 'DROP PUBLICATION IF EXISTS \"${slot}\"'")
        [ "${waiting}" -eq 1 ] && break
        kill -0 "${pid}" 2>/dev/null || break
        sleep 0.1
    done
    [ "${waiting}" -eq 1 ] || { cat "${dir}-first.log"; echo 'FAIL: first restart did not block at cleanup' >&2; exit 1; }

    expect "${INTERNAL}" 'Work directory is in use' "${dir}-second.log" \
        timeout 12s pgcopydb "${replacement[@]}" --slot-name "${slot}_second" --origin "${origin}_second"
    expect "${INTERNAL}" 'Work directory is in use' "${dir}-contended-cleanup.log" \
        timeout 12s pgcopydb stream cleanup --dir "${dir}" --slot-name "${slot}" --origin "${origin}"
    check 'the first restart still owns the original directory' 'original work directory' "$(cat "${dir}/restart-marker")"

    restart_release "${SRC}" "${dir}"
    wait "${pid}" || first_rc=$?
    pid=''
    if [ "${first_rc}" -ne "${SOURCE}" ] || ! grep -qF 'entry "ww.restart_missing" matches 0 published tables' "${dir}-first.log"; then
        cat "${dir}-first.log"
        echo "FAIL: first restart exit ${first_rc}" >&2
        exit 1
    fi
    test ! -e "${dir}/restart-marker"
    check 'concurrent restart preserved the decoy slot' "${slot}_w1" \
          "$(sql "${SRC}" -c "select string_agg(slot_name, ',' order by slot_name) from pg_replication_slots where slot_name like '${slot}%'")"
    check 'concurrent restart preserved the decoy publication' "${slot}_t1" \
          "$(sql "${SRC}" -c "select string_agg(pubname, ',' order by pubname) from pg_publication where pubname like '${slot}%'")"
    check 'concurrent restart preserved the decoy origin' "${origin}_w2" \
          "$(sql "${TGT}" -c "select string_agg(roname, ',' order by roname) from pg_replication_origin where roname like '${origin}%'")"
    no_pgcopydb 'the concurrent restart case'
    sql "${SRC}" -c "select pg_drop_replication_slot('${slot}_w1')" \
                 -c "drop publication ${slot}_t1" > /dev/null
    sql "${TGT}" -c "select pg_replication_origin_drop('${origin}_w2')" > /dev/null
    reset_target
)

restart_interrupted() (
    local dir=/tmp/restart-interrupted slot=restart_interrupted origin=restart_interrupted_origin
    local before pid='' holder=''
    local -a replacement=(clone --follow --restart --follow-mode sqlite --wal-workers 3
                          --dir "${dir}" --slot-name "${slot}_next" --origin "${origin}_next"
                          --wal-high-traffic-tables ww.restart_missing)
    trap restart_hold_cleanup EXIT
    restart_seed "${dir}" "${slot}" "${origin}"

    # A held target origin fails cleanup after the owned source objects were removed.
    restart_hold "${TGT}" "${dir}" "select pg_replication_origin_session_setup('${origin}');"
    expect "${INTERNAL}" "Failed to drop replication origin \"${origin}\"" "${dir}-first.log" \
        timeout -k 3s 12s pgcopydb "${replacement[@]}"
    restart_release "${TGT}" "${dir}"
    check 'interrupted cleanup already removed the source objects' '0 0' \
          "$(sql "${SRC}" -c "select count(*) from pg_replication_slots where slot_name = '${slot}'") $(sql "${SRC}" -c "select count(*) from pg_publication where pubname = '${slot}'")"

    sql "${TGT}" -c "select pg_replication_origin_drop('${origin}'), pg_replication_origin_drop('${origin}_w1')" > /dev/null
    create_reused_objects "${slot}" "${origin}"
    before=$(reused_objects "${slot}" "${origin}")
    check 'all interrupted names have new owners' 4 "$(wc -l <<< "${before}" | tr -d ' ')"
    expect "${INTERNAL}" 'cleanup was interrupted' "${dir}-retry.log" \
        timeout 12s pgcopydb "${replacement[@]}"
    expect "${INTERNAL}" 'cleanup was interrupted' "${dir}-explicit-cleanup.log" \
        timeout 12s pgcopydb stream cleanup --dir "${dir}" --slot-name "${slot}" --origin "${origin}"
    check 'retry kept the new owners of the interrupted names' "${before}" "$(reused_objects "${slot}" "${origin}")"
    no_pgcopydb 'a refused retry after interrupted cleanup'
    drop_reused_objects "${slot}" "${origin}"
)

case "${CASE:-all}" in
    all|restart) restart_topology; restart_reuse; restart_concurrent; restart_interrupted ;;
    restart-topology) restart_topology ;;
    restart-reuse) restart_reuse ;;
    restart-concurrent) restart_concurrent ;;
    restart-interrupted) restart_interrupted ;;
    *) echo "FAIL: unknown case ${CASE}" >&2; exit 1 ;;
esac
if [[ ${CASE:-all} = restart* ]]; then
    exit 0
fi

#
# convergence: three workers replay a concurrent write load exactly once
#
sql "${SRC}" -c "select pg_drop_replication_slot(slot_name) from pg_replication_slots" \
             -c "drop publication ${S}_t1, ${S}_t1x" \
             -c 'drop schema ww cascade' > /dev/null
sql "${TGT}" -c "select pg_replication_origin_drop(roname) from pg_replication_origin" > /dev/null

sql "${SRC}" <<'SQL'
create schema cv;
create table cv.hot(id bigserial primary key, n bigint not null);
create table cv.acct(id integer primary key, balance bigint not null);
create table cv.evt(id bigint not null, kind text not null);
alter table cv.evt replica identity full;
create table cv.p(id integer not null, k integer not null, v text,
                  primary key (k, id)) partition by range (k);
create table cv.p1 partition of cv.p for values from (0) to (1000);
create table cv.p2 partition of cv.p for values from (1000) to (3000);
create table cv.g(id integer primary key, a integer not null,
                  b integer generated always as (a * 2) stored);
insert into cv.hot(n) select i from generate_series(1, 1000) i;
insert into cv.acct select i, 1000 from generate_series(0, 99) i;
insert into cv.evt select i, 'seed' from generate_series(-100, 0) i;
insert into cv.p select i, i, 'seed' from generate_series(0, 999) i;
insert into cv.g(id, a) select i, i from generate_series(1, 100) i;
create publication userpub for table cv.acct;
create publication pgcopydb_t9x for table cv.evt;
SQL

CV_TABLES='cv.acct cv.evt cv.g cv.hot cv.p1 cv.p2'

# Each transaction crosses several tables, including a keyless table.
round() {
    local i=$1
    sql "${SRC}" -1 \
        -c "insert into cv.hot(n) values (${i})" \
        -c "update cv.hot set n = n + 1 where id = ${i}" \
        -c "update cv.acct set balance = balance - 1 where id = ${i} % 100" \
        -c "update cv.acct set balance = balance + 1 where id = (${i} + 1) % 100" \
        -c "insert into cv.evt values (${i}, 'ins'), (${i}, 'ins')" \
        -c "update cv.evt set kind = 'upd' where id = ${i} - 3" \
        -c "delete from cv.evt where id = ${i} - 7" \
        -c "update cv.p set k = k + 1000 where k = ${i} % 1000" \
        -c "insert into cv.p values (${i} + 100000, ${i} % 3000, 'w')" \
        -c "insert into cv.g(id, a) values (${i} + 100000, ${i})" \
        -c "update cv.g set a = a + 1 where id = ${i} % 100 + 1"
}

writer() {
    local i=0
    while [ ! -e /tmp/cv-stop ]; do
        i=$((i + 1))
        round "${i}"
    done
    echo "${i}" > /tmp/cv-rounds
}

counts() {
    local t out=''
    for t in ${CV_TABLES}; do
        out="${out} ${t}:$(sql "$1" -c "select count(*) || ':' || md5(coalesce(string_agg(x::text, ',' order by x::text), '')) from ${t} x")"
    done
    echo "${out# }"
}

rm -f /tmp/cv-stop /tmp/cv-rounds
writer &
writer_pid=$!

# the writer must be running before the clone starts
for _ in $(seq 60); do
    [ "$(sql "${SRC}" -c 'select count(*) from cv.hot')" -gt 1010 ] && break
    sleep 0.5
done
check 'writer running before the clone' t \
      "$(sql "${SRC}" -c 'select count(*) > 1010 from cv.hot')"

dir=/tmp/cv
log=/tmp/cv.log
env PGCOPYDB_WAL_WORKERS=3 \
    pgcopydb clone --follow --dir "${dir}" > "${log}" 2>&1 &
pid=$!

for _ in $(seq 240); do
    running && break
    kill -0 "${pid}" 2> /dev/null || break
    sleep 0.5
done
touch /tmp/cv-stop
wait "${writer_pid}"
if ! running; then
    kill "${pid}" 2> /dev/null || true
    cat "${log}"
    echo "FAIL convergence: the apply of three WAL workers did not start" >&2
    exit 1
fi
rounds=$(cat /tmp/cv-rounds)
echo "writer committed ${rounds} transactions"

fail_cv() {
    test -z "${paused:-}" || kill -CONT "${paused}" 2>/dev/null || true
    kill "${pid}" 2>/dev/null || true
    cat "${log}"
    echo "FAIL convergence: $*" >&2
    exit 1
}

origin_max() {
    sql "${TGT}" -c "select remote_lsn from pg_replication_origin_status order by remote_lsn desc limit 1"
}

replay() { pgcopydb stream sentinel get --dir "${dir}" --replay-lsn; }
lsn_lt() { [ "$(sql "${SRC}" -c "select '$1'::pg_lsn < '$2'")" = t ]; }

# Drain the writer's tail so the first independent transaction queues on worker 0.
for _ in $(seq 120); do
    if [ "$(sql "${TGT}" -c 'select count(*) from cv.hot')" -eq $((1000 + rounds)) ] &&
       [ "$(replay)" = "$(origin_max)" ]; then
        break
    fi
    kill -0 "${pid}" 2> /dev/null || fail_cv 'clone --follow exited before convergence'
    sleep 0.5
done
check 'all writer transactions applied' "$((1000 + rounds))" \
      "$(sql "${TGT}" -c 'select count(*) from cv.hot')"
baseline=$(replay)
check 'writer tail checkpointed' "$(origin_max)" "${baseline}"
lsn_lt 0/0 "${baseline}" || fail_cv 'replay checkpoint stayed at 0/0'

paused=$(pgrep -f '^pgcopydb: follow apply 0( |$)') || fail_cv 'no apply worker 0'
kill -STOP "${paused}"
xid=$(sql "${SRC}" -c 'begin; select txid_current(); insert into cv.acct values (1000000, 1); commit')
for i in $(seq 1000001 1000012); do
    sql "${SRC}" -c "insert into cv.acct values (${i}, 1)"
done

# A peer must commit beyond the paused transaction while the checkpoint holds
# the previous contiguous prefix and the paused row remains absent.
held=false
since=0
for _ in $(seq 100); do
    kill -0 "${pid}" 2> /dev/null || fail_cv 'clone --follow exited with a paused worker'
    blocked=$(pgcopydb list spool --json --dir "${dir}" |
        jq -r --argjson xid "${xid}" '.[] | select(.xid == $xid) | .end_lsn')
    if [ -n "${blocked}" ] && lsn_lt "${blocked}" "$(origin_max)" &&
       [ "$(replay)" = "${baseline}" ] &&
       [ "$(sql "${TGT}" -c 'select count(*) from cv.acct where id = 1000000')" -eq 0 ]; then
        if [ "${since}" -eq 0 ]; then
            since=${SECONDS}
        elif [ $((SECONDS - since)) -ge 2 ]; then
            held=true
            break
        fi
    else
        since=0
    fi
    sleep 0.2
done
kill -CONT "${paused}"
paused=''
${held} || fail_cv 'the replay checkpoint did not hold below the paused transaction'
echo 'OK a peer advanced beyond the paused transaction while replay stayed at the preceding checkpoint'

expect 0 'endpos' /tmp/cv-endpos.log \
       env PGCOPYDB_WAL_WORKERS=3 pgcopydb stream sentinel set endpos --current --dir "${dir}"
wait_exit 240
[ "${rc}" -eq 0 ] || fail_cv "clone --follow exit ${rc}"
settled 'the convergence run'
grep -qF 'Follow mode is now done, 3 WAL workers reached endpos' "${log}" ||
    fail_cv 'the supervisor did not report a finished run'
if grep -E ' (ERROR|FATAL) ' "${log}"; then
    fail_cv 'the run logged errors'
fi

check 'per-table counts and contents' "$(counts "${SRC}")" "$(counts "${TGT}")"
check 'keyless duplicates kept' t \
      "$(sql "${TGT}" -c "select count(*) > count(distinct (id, kind)) from cv.evt")"
pgcopydb compare data --dir /tmp/cv-compare
target_publications convergence 'pgcopydb_t9x=cv.evt userpub=cv.acct'

endpos=$(pgcopydb stream sentinel get --dir "${dir}" --endpos)
check 'three origins reached endpos' "${S}:t,${S}_w1:t,${S}_w2:t" \
      "$(sql "${TGT}" -c "select string_agg(external_id || ':' || (remote_lsn >= '${endpos}')::text::char, ',' order by external_id collate \"C\") from pg_replication_origin_status")"
wait_slots_inactive
expect 0 "Dropping replication slot \"${S}\"" /tmp/cv-cleanup.log \
       pgcopydb stream cleanup --dir "${dir}"

#
# The supervisor stops all peers when any single-slot child fails.
#
dir=/tmp/kill

fail_kill() {
    kill -CONT "${pid}" 2> /dev/null || true
    kill "${pid}" 2> /dev/null || true
    cat "${log}"
    echo "FAIL: $*" >&2
    exit 1
}

start_follow() {
    log=$1
    shift
    pgcopydb follow --dir "${dir}" --wal-workers 3 "$@" > "${log}" 2>&1 &
    pid=$!
    local apply=false
    for _ in $(seq 240); do
        kill -0 "${pid}" 2> /dev/null || break
        running && return
        if ! ${apply} && pgrep -f '^pgcopydb: follow receive( |$)' > /dev/null; then
            pgcopydb stream sentinel set apply --dir "${dir}" >> "${log}" 2>&1
            apply=true
        fi
        sleep 0.5
    done
    fail_kill 'single-slot processes did not start'
}

child_failure() {
    local signal=$1 title=$2 role=$3 child
    child=$(pgrep -P "${pid}" -f "^${title}( |$)") || fail_kill "no ${role} process"
    kill "-${signal}" "${child}"
    wait_exit
    if [ "${rc}" -eq 0 ] || [ "${rc}" -eq 124 ] ||
       ! grep -qF "Single-slot ${role} process ${child} exited early" "${log}"; then
        fail_kill "SIG${signal} to ${role} left exit ${rc}"
    fi
    settled "SIG${signal} to ${role}"
    wait_slots_inactive
}

start_follow /tmp/kill-apply.log
child_failure KILL 'pgcopydb: follow apply 0' apply
start_follow /tmp/kill-short.log --resume --not-consistent
child_failure TERM 'pgcopydb: follow apply 1' apply
start_follow /tmp/kill-dispatch.log --resume --not-consistent
child_failure KILL 'pgcopydb: follow dispatch' dispatch

start_follow /tmp/kill-supervisor.log --resume --not-consistent
kill -KILL "${pid}"
wait "${pid}" || true
settled 'a killed supervisor, within 15 s'
wait_slots_inactive

# With endpos ahead, stopping the children while the supervisor is paused
# must never let it report completion.
start_follow /tmp/kill-stop.log --resume --not-consistent
expect 0 'FF/0' /tmp/kill-endpos.log pgcopydb stream sentinel set endpos --dir "${dir}" FF/0
children=$(pgrep -P "${pid}" -f '^pgcopydb: follow (receive|dispatch|apply [0-9]+)( |$)' | paste -sd ' ')
[ "$(wc -w <<< "${children}")" -eq 5 ] || fail_kill "unexpected single-slot children: [${children}]"

before=$(origin_max)
kill -STOP "${pid}"
round "$((rounds + 1))"
for _ in $(seq 60); do
    lsn_lt "${before}" "$(origin_max)" && break
    sleep 0.5
done
lsn_lt "${before}" "$(origin_max)" || fail_kill 'no worker applied while the supervisor was paused'

# shellcheck disable=SC2086
kill -TERM ${children}
for _ in $(seq 60); do
    zombies=$(ps -o stat= -p "${children// /,}" | grep -c Z || true)
    [ "${zombies}" -eq 5 ] && break
    sleep 0.5
done
[ "${zombies}" -eq 5 ] || fail_kill "only ${zombies} children stopped"
kill -TERM "${pid}"
kill -CONT "${pid}"
wait_exit
settled 'a stop request'
if [ "${rc}" -eq 0 ] || [ "${rc}" -eq 124 ] ||
   grep -qF 'Follow mode is now done' "${log}" ||
   ! grep -qF 'Single-slot follow was asked to stop' "${log}"; then
    fail_kill "children stopped by a signal left exit ${rc}"
fi

wait_slots_inactive
expect 0 "Dropping replication slot \"${S}\"" /tmp/kill-cleanup.log \
       pgcopydb stream cleanup --dir "${dir}"
check 'objects left at the end' '0 0 0' \
      "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots') $(sql "${SRC}" -c "select count(*) from pg_publication where pubname not in (${USER_PUBS})") $(sql "${TGT}" -c 'select count(*) from pg_replication_origin')"
