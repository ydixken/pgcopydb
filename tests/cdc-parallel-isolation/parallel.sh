#!/usr/bin/env bash
set -euo pipefail

dir=$(mktemp -d /tmp/isolation-workers.XXXXXX)
src() { psql -XAtq -v ON_ERROR_STOP=1 -d "${PGCOPYDB_SOURCE_PGURI}" "$@"; }
tgt() { psql -XAtq -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
pid='' holder='' w0='' w1=''
cleanup() {
    local rc=$?
    trap - EXIT
    for w in "${w0}" "${w1}"; do test -z "${w}" || kill -CONT "${w}" 2>/dev/null || true; done
    test -z "${holder}" || kill "${holder}" 2>/dev/null || true
    test -z "${pid}" || kill -KILL -- "-${pid}" 2>/dev/null || true
    test "${rc}" -eq 0 || tail -80 "${dir}/follow.log" >&2 || true
    exit "${rc}"
}
trap cleanup EXIT
await() {
    local end=$((SECONDS + 50)) reason=$1
    shift
    until "$@"; do
        test -z "${pid}" || kill -0 "${pid}" 2>/dev/null || {
            if grep -q 'lock timeout' "${dir}/follow.log"; then fail 'worker inherited lock timeout'; fi
            fail "follow exited waiting for ${reason}"
        }
        (( SECONDS < end )) || fail "${reason}"
        sleep 0.1
    done
}
pgcopydb ping
src -c 'create database g16_isolation'
tgt -c 'create database g16_isolation'
export PGCOPYDB_SOURCE_PGURI="${PGCOPYDB_SOURCE_PGURI%/*}/g16_isolation"
export PGCOPYDB_TARGET_PGURI="${PGCOPYDB_TARGET_PGURI%/*}/g16_isolation"
src <<'SQL'
create table audit_worker(k integer, n integer, pid integer, isolation text,
    sync_commit text, lock_timeout text, idle_in_txn text, idle_session text, txn_timeout text);
create function record_settings(k integer, n integer) returns boolean language plpgsql as $$
begin
    if n > 0 and current_setting('session_replication_role') = 'replica' then
        insert into audit_worker values (k,n,pg_backend_pid(),current_setting('transaction_isolation'),
            current_setting('synchronous_commit'),current_setting('lock_timeout'),
            current_setting('idle_in_transaction_session_timeout'),current_setting('idle_session_timeout'),
            current_setting('transaction_timeout',true));
    end if;
    return true;
end $$;
create table first_group(k integer primary key, n integer check(record_settings(k,n)));
insert into first_group values (1,0),(2,0);
SQL
version=$(tgt -c 'show server_version_num')
tgt -c "alter role current_user in database g16_isolation set default_transaction_isolation='repeatable read'" \
    -c "alter role current_user in database g16_isolation set synchronous_commit=off" \
    -c "alter role current_user in database g16_isolation set lock_timeout='2s'" \
    -c "alter role current_user in database g16_isolation set idle_in_transaction_session_timeout='12s'" \
    -c "alter role current_user in database g16_isolation set idle_session_timeout='12s'"
if (( version >= 170000 )); then tgt -c "alter role current_user in database g16_isolation set transaction_timeout='20s'"; fi
defaults=$(tgt -c "select concat_ws('/', current_setting('transaction_isolation'),current_setting('synchronous_commit'),current_setting('lock_timeout'),current_setting('idle_in_transaction_session_timeout'),current_setting('idle_session_timeout'))")
[[ ${defaults} == 'repeatable read/off/2s/12s/12s' ]] || fail 'target defaults do not exercise the pins'

setsid pgcopydb clone --follow --wal-workers 2 --verbose --dir "${dir}/db" > "${dir}/follow.log" 2>&1 &
pid=$!
await 'parallel dispatcher did not start' grep -q 'Started single-slot dispatch process' "${dir}/follow.log"
w0=$(pgrep -f '^pgcopydb: follow apply 0( |$)'); w1=$(pgrep -f '^pgcopydb: follow apply 1( |$)')
kill -STOP "${w0}" "${w1}"
stopped() { [[ $(ps -o stat= -p "${w0}") == *T* && $(ps -o stat= -p "${w1}") == *T* ]]; }
await 'both workers must be stopped before assigning the first group' stopped

# Two uncommitted writers force the third transaction to wait across workers.
src -c 'update first_group set n=1 where k=1' -c 'update first_group set n=1 where k=2' \
    -c 'update first_group set n=2 where k in (1,2)'
assignments() {
    local file="${dir}/first.assignments"
    local segments=("${dir}"/db/cdc/*.asg)
    [[ -f ${segments[0]} ]] && cat "${segments[@]}" >"${file}" || return 1
    # Three 27-byte assignments, with a nine-byte cross-worker wait on the third.
    [[ $(wc -c < "${file}") -ge 90 ]] &&
        [[ $(od -An -tu1 -j 16 -N 3 "${file}" | xargs) == '0 0 0' ]] &&
        [[ $(od -An -tu1 -j 43 -N 3 "${file}" | xargs) == '1 0 0' ]] &&
        [[ $(od -An -tu1 -j 70 -N 3 "${file}" | xargs) == '0 0 1' ]]
}
await 'first group has no recorded cross-worker dependency' assignments

# Hold the target row until the live worker has waited beyond its inherited timeout.
mkfifo "${dir}/holder.in"
PGAPPNAME=g16_holder psql -XAtq -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" \
    < "${dir}/holder.in" > "${dir}/holder.log" 2>&1 &
holder=$!
exec 3>"${dir}/holder.in"
echo 'begin; set local idle_in_transaction_session_timeout=0; select k from first_group where k=2 for update;' >&3
await 'third session did not acquire the row' grep -qx 2 "${dir}/holder.log"
kill -CONT "${w0}" "${w1}"
waiting() { [[ $(tgt -c "select count(*) from pg_stat_activity where application_name like '%follow apply 1%' and wait_event_type='Lock'") == 1 ]]; }
await 'worker 1 never waited on the third session' waiting
start=${SECONDS}
while (( SECONDS - start < 3 )); do
    if ! waiting; then
        for _ in {1..20}; do
            grep -qi 'lock timeout' "${dir}/follow.log" && fail 'worker inherited lock timeout'
            sleep 0.1
        done
        fail 'third session did not hold its lock past the role timeout'
    fi
    sleep 0.1
done
echo 'commit;' >&3
exec 3>&-
wait "${holder}"; holder=
applied() { [[ $(tgt -c 'select count(*) from audit_worker') == 4 ]]; }
await 'the first group did not commit on the target' applied
[[ $(tgt -c 'select count(distinct pid) from audit_worker where n=1') == 2 ]] || fail 'first group did not reach two worker backends'
for col in isolation sync_commit lock_timeout idle_in_txn idle_session txn_timeout; do
    case ${col} in
        isolation) want='read committed';;
        sync_commit) want=on;;
        txn_timeout) (( version >= 170000 )) || continue; want=0;;
        *) want=0;;
    esac
    [[ $(tgt -c "select count(*) from audit_worker where ${col} is distinct from '${want}'") == 0 ]] ||
        fail "worker inherited ${col}"
done

# Sample the actual apply connections from the first statements, excluding their controls.
quiet_end=$((SECONDS + 22))
while (( SECONDS < quiet_end )); do
    recent=$(tgt -c "select count(*) from pg_stat_activity where pid in (select distinct pid from audit_worker) and clock_timestamp()-state_change <= interval '15 seconds'")
    [[ ${recent} == 2 ]] || fail 'both worker backends must show activity within 15 seconds'
    sleep 0.5
done
end=$(src -c 'select pg_current_wal_flush_lsn()')
pgcopydb stream sentinel set endpos --dir "${dir}/db" "${end}" >/dev/null
ended() { ! kill -0 "${pid}" 2>/dev/null; }
await 'follow did not finish at endpos' ended
wait "${pid}"; pid=; w0=; w1=
[[ $(tgt -c 'select string_agg(n::text,chr(44) order by k) from first_group') == '2,2' ]] || fail 'cross-worker target rows differ'
pgcopydb stream cleanup --dir "${dir}/db"
echo 'PASS: first-group settings and quiet sessions on two workers'
