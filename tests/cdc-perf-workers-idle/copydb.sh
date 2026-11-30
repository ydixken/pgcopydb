#! /bin/bash

set -euo pipefail

if [[ -n ${PGCOPYDB_TEST_BINARY_DIR:-} ]]; then
    export PATH="${PGCOPYDB_TEST_BINARY_DIR}:${PATH}"
fi

# The source slot must advance while an idle worker stays at its initial origin.
# A first insert into an idle table must arrive under load at a finite endpos.
# The keyless table id.ev exposes duplicate apply as a count.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}
S=pgcopydb
dir=/tmp/idle
log=/tmp/idle.log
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

sql() { timeout 120s psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
fail() { tail -n 60 "${log}"; echo "FAIL: $*" >&2; exit 1; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}" || fail "${1}"; }
lsn_cmp() { sql "${SRC}" -c "select '$1'::pg_lsn $2 '$3'::pg_lsn"; }
confirmed() { sql "${SRC}" -c "select confirmed_flush_lsn from pg_replication_slots where slot_name = '$1'"; }

case ${CASE:-all} in all|checkpoint) ;; *) fail "unknown case ${CASE}" ;; esac
pgcopydb ping

sql "${SRC}" <<'SQL'
create schema id;
create table id.hot(id bigserial primary key, n bigint not null);
create table id.ev(i bigint not null, v text not null);
alter table id.ev replica identity full;
create table id.idle1(id integer primary key, v text);
create table id.idle2(id integer primary key, v text);
insert into id.hot(n) select i from generate_series(1, 100) i;
insert into id.ev select i, 'seed' from generate_series(1, 10) i;
insert into id.idle1 select i, 'seed' from generate_series(1, 10) i;
insert into id.idle2 select i, 'seed' from generate_series(1, 10) i;
SQL

pgcopydb clone --follow --verbose --dir "${dir}" --wal-workers 3 > "${log}" 2>&1 &
pid=$!
for _ in $(seq 240); do
    grep -q 'Started single-slot dispatch process' "${log}" && break
    kill -0 "${pid}" 2> /dev/null || break
    sleep 0.5
done
grep -q 'Started single-slot dispatch process' "${log}" || fail 'dispatcher did not start'
check 'source slot and publication' "${S} ${S}" \
      "$(sql "${SRC}" -c 'select slot_name from pg_replication_slots') $(sql "${SRC}" -c 'select pubname from pg_publication')"
check 'target origins' "${S} ${S}_w1 ${S}_w2" \
      "$(sql "${TGT}" -c 'select string_agg(roname, chr(32) order by roname collate "C") from pg_replication_origin')"

# Stop the first worker before the source produces its first CDC transaction.
w0=$(pgrep -f '^pgcopydb: follow apply 0( |$)') || fail 'missing first apply worker'
kill -STOP "${w0}"
for _ in $(seq 50); do
    [[ $(ps -o stat= -p "${w0}") == *T* ]] && break
    sleep 0.1
done
[[ $(ps -o stat= -p "${w0}") == *T* ]] || fail 'first worker did not stop'
sql "${SRC}" -c 'truncate id.idle2'
assignment=
for _ in $(seq 100); do
    assignment=$(find "${dir}/cdc" -name '*.asg' -print -quit)
    [[ -n ${assignment} && $(wc -c < "${assignment}") -ge 27 ]] && break
    sleep 0.2
done
[[ -n ${assignment} && $(wc -c < "${assignment}") -ge 27 ]] || fail 'first barrier was not assigned'
check 'first assignment is worker zero and a barrier' '0 1 0' \
      "$(od -An -tu1 -j 16 -N 3 "${assignment}" | xargs)"
check 'first barrier has not reached the target' 10 "$(sql "${TGT}" -c 'select count(*) from id.idle2')"
catalog="${dir}/schema/source.db"
created=$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")
checkpoint() { sqlite3 -init /dev/null -batch -noheader -list -readonly -cmd '.timeout 2000' "${catalog}" "select $1 from sentinel where id=1"; }
check 'W is persisted before the first barrier executes' "${created} 24" \
      "$(checkpoint replay_lsn) $(checkpoint 'length(required_origins)')"
kill -CONT "${w0}"
for _ in $(seq 120); do
    [[ $(sql "${TGT}" -c 'select count(*) from id.idle2') == 0 ]] && break
    sleep 0.2
done
check 'first barrier reached the target' 0 "$(sql "${TGT}" -c 'select count(*) from id.idle2')"
for _ in $(seq 60); do
    [[ $(lsn_cmp "$(checkpoint replay_lsn)" '>' "${created}") == t ]] && break
    sleep 0.2
done
check 'idle worker still has the bootstrap origin' "${created}" \
      "$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")"
check 'W advances past the idle origin' t "$(lsn_cmp "$(checkpoint replay_lsn)" '>' "${created}")"
if [[ ${CASE:-all} == checkpoint ]]; then
    pgcopydb stream sentinel set endpos --dir "${dir}" "$(sql "${SRC}" -c 'select pg_current_wal_flush_lsn()')"
    for _ in $(seq 240); do
        kill -0 "${pid}" 2>/dev/null || break
        sleep 0.5
    done
    ! kill -0 "${pid}" 2>/dev/null || fail 'checkpoint run did not finish'
    wait "${pid}" || fail 'checkpoint run failed'
    pgcopydb stream cleanup --dir "${dir}"
    exit 0
fi

# A transaction at a time leaves the other workers idle.
created=$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")
first=$(confirmed "${S}")
for i in 101 102; do
    sql "${SRC}" -c "insert into id.hot(n) values (${i})"
    for _ in $(seq 120); do
        kill -0 "${pid}" 2> /dev/null || fail 'clone --follow exited'
        now=$(confirmed "${S}")
        applied=$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}', true)")
        if [ "$(lsn_cmp "${applied}" '>' "${first}")" = t ] &&
           [ "$(lsn_cmp "${now}" '>=' "${applied}")" = t ]; then
            break
        fi
        sleep 0.5
    done
    check "origin advanced after insert ${i}" t "$(lsn_cmp "${applied}" '>' "${first}")"
    check "slot confirmed insert ${i}" t "$(lsn_cmp "${now}" '>=' "${applied}")"
    check "insert ${i} applied" 1 "$(sql "${TGT}" -c "select count(*) from id.hot where n = ${i}")"
    first=${now}
done
check 'endpos unset' 0/0 "$(pgcopydb stream sentinel get --endpos --dir "${dir}")"
check 'idle origin unchanged' "${created}" \
      "$(sql "${TGT}" -c "select pg_replication_origin_progress('${S}_w2', true)")"

rm -f /tmp/stop
(
    i=102
    while [ ! -e /tmp/stop ]; do
        i=$((i + 1))
        sql "${SRC}" -c "insert into id.hot(n) values (${i})" \
                     -c "insert into id.ev values (${i} + 1000, 'w'), (${i} + 1000, 'w')"
    done
) &
writer_pid=$!

# endpos goes ahead of the WAL first, so a worker that stops on a keepalive
# below endpos misses the late insert
pgcopydb stream sentinel set endpos --dir "${dir}" \
         "$(sql "${SRC}" -c "select pg_current_wal_lsn() + 256 * 1024 * 1024")" > /dev/null
endpos=$(pgcopydb stream sentinel get --endpos --dir "${dir}")
for _ in $(seq 60); do
    grep -qF "endpos is now set to ${endpos}" "${log}" && break
    kill -0 "${pid}" 2> /dev/null || break
    sleep 0.5
done
grep -qF "endpos is now set to ${endpos}" "${log}" || fail 'receiver did not read endpos'
# The late insert follows a large transaction and must still reach the target.
sql "${SRC}" -c "insert into id.hot(n) select -i from generate_series(1, 500000) i"
sql "${SRC}" -c "insert into id.idle1 values (100, 'late')"
hot=$(sql "${SRC}" -c 'select count(*) from id.hot')
ev=$(sql "${SRC}" -c 'select count(*) from id.ev')
check 'late insert below endpos' t "$(lsn_cmp "${endpos}" '>' "$(sql "${SRC}" -c 'select pg_current_wal_lsn()')")"
kill -0 "${pid}" 2> /dev/null || fail 'clone --follow exited before endpos'

# segment switches carry the WAL past endpos while the load goes on
for _ in $(seq 100); do
    [ "$(lsn_cmp "$(sql "${SRC}" -c 'select pg_current_wal_lsn()')" '>' "${endpos}")" = t ] && break
    sql "${SRC}" -c 'select pg_switch_wal()' > /dev/null
    sleep 0.2
done
check 'WAL past endpos' t "$(lsn_cmp "$(sql "${SRC}" -c 'select pg_current_wal_lsn()')" '>' "${endpos}")"
t0=${SECONDS}

rc=124
while [ $((SECONDS - t0)) -le 120 ]; do
    if ! kill -0 "${pid}" 2> /dev/null; then
        rc=0
        wait "${pid}" || rc=$?
        break
    fi
    sleep 0.5
done
elapsed=$((SECONDS - t0))
kill -0 "${writer_pid}" || fail 'the load stopped before the run exited'
touch /tmp/stop
wait "${writer_pid}"
writer_pid=
[ "${rc}" -eq 0 ] || fail "clone --follow exit ${rc} after ${elapsed} s"
echo "clone --follow exited ${elapsed} s after endpos ${endpos}"
grep -qF 'Follow mode is now done, 3 WAL workers reached endpos' "${log}" || fail 'not every worker reached endpos'

check 'late insert into an idle table' late "$(sql "${TGT}" -c 'select v from id.idle1 where id = 100')"
for t in id.idle1 id.idle2; do
    check "${t} contents" "$(sql "${SRC}" -c "select md5(string_agg(x::text, ',' order by x::text)) from ${t} x")" \
          "$(sql "${TGT}" -c "select md5(string_agg(x::text, ',' order by x::text)) from ${t} x")"
done
check 'hot rows committed before endpos' t "$(sql "${TGT}" -c "select count(*) >= ${hot} from id.hot")"
check 'keyless rows committed before endpos' t "$(sql "${TGT}" -c "select count(*) >= ${ev} from id.ev")"
check 'keyless rows applied once' 0 \
      "$(sql "${TGT}" -c "select count(*) from (select i from id.ev where i > 1000 group by i having count(*) <> 2) x")"
check 'origins at endpos' 3 \
      "$(sql "${TGT}" -c "select count(*) from pg_replication_origin where pg_replication_origin_progress(roname, true) = '${endpos}'")"

pgcopydb stream cleanup --dir "${dir}" > /tmp/idle-cleanup.log 2>&1 || { cat /tmp/idle-cleanup.log; fail 'cleanup'; }
check 'objects left' '0 0 0' \
      "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots') $(sql "${SRC}" -c 'select count(*) from pg_publication') $(sql "${TGT}" -c 'select count(*) from pg_replication_origin')"
echo 'PASS: an idle WAL worker advances, receives a late insert and stops in time'
