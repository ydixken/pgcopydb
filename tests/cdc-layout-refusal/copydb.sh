#! /bin/bash

# A work directory belongs to the mode that started it.  The binary of
# 9d8b660 must resume what this binary writes without a mode, this binary
# without a mode must resume what 9d8b660 wrote, and performance mode must
# refuse that directory before it changes anything in it.
#
# The two-worker cases use real follow runs to create their layouts.

set -euo pipefail

NEW=pgcopydb
OLD=pgcopydb-9d8b660
REFUSAL='Refusing the work directory: '
SLOT_NAMES="^pgcopydb(_w[0-9]+)?$"
PUBLICATION_NAMES="^pgcopydb(_t[0-9]+)?$"
tc=one

on_exit() {
    local status=$?
    trap - EXIT
    pkill -KILL -x pgcopydb 2> /dev/null || true
    pkill -KILL -x "${OLD}" 2> /dev/null || true
    exit "${status}"
}
trap on_exit EXIT

fail() {
    local log
    for log in "/tmp/${tc}"/*.log; do
        test ! -f "${log}" || { echo "==> ${log}"; tail -n 40 "${log}"; }
    done
    echo "FAIL [${tc}]: $*" >&2
    exit 1
}

src() { timeout 60s psql -X -q -At -v ON_ERROR_STOP=1 -d "${PGCOPYDB_SOURCE_PGURI}" "$@"; }
tgt() { timeout 60s psql -X -q -At -v ON_ERROR_STOP=1 -d "${PGCOPYDB_TARGET_PGURI}" "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}" || fail "${1}"; }
lite() { timeout 10s sqlite3 -readonly -init /dev/null -batch -noheader "$1" "$2"; }

rows() { tgt -c "select coalesce(string_agg(id::text, ',' order by id), 'none') from t"; }
rows_are() { test "$(rows)" = "$1"; }
source_rows() { src -c "select string_agg(id::text, ',' order by id) from t"; }
table_data() { "$1" -c 'select id, v from t order by id; select id from u order by id'; }
tables_match() {
    local source target
    source=$(table_data src) && target=$(table_data tgt) && [ "${source}" = "${target}" ]
}
slots() { src -c "select slot_name from pg_replication_slots where slot_name ~ '${SLOT_NAMES}' order by slot_name"; }
publications() { src -c "select pubname from pg_publication where pubname ~ '${PUBLICATION_NAMES}' order by pubname"; }
origins() { tgt -c "select roname from pg_replication_origin where roname ~ '${SLOT_NAMES}' order by roname"; }

begin_case() {
    tc=$1
    mkdir -p "/tmp/${tc}"
    echo "=== ${tc}"
}

# SQLite dumps include committed data still in the journal.
record() {
    src -c "select slot_name, restart_lsn, confirmed_flush_lsn from pg_replication_slots where slot_name ~ '${SLOT_NAMES}' order by slot_name" || return
    publications || return
    tgt -c "select external_id, remote_lsn, local_lsn from pg_replication_origin_status where external_id ~ '${SLOT_NAMES}' order by external_id" || return
    table_data tgt || return
    lite "$1/schema/source.db" 'select * from sentinel' || return
    (
        cd "$1" || exit
        find . \( -type f -o -type l \) ! -name '*.pid' ! -name '*-shm' ! -name '*-wal' | sort |
            while IFS= read -r f; do
                printf '%s ' "${f}"
                if [ -L "${f}" ]; then
                    readlink "${f}" || exit
                elif [[ ${f} == *.db ]]; then
                    lite "${f}" .dump | sha256sum || exit
                else
                    sha256sum < "${f}" || exit
                fi
            done
    )
}

frozen() {
    local after
    after=$(record "$2")
    diff -u <(printf '%s\n' "$3") <(printf '%s\n' "${after}") ||
        fail "$1 changed the slot, catalog or CDC state"
    echo "$1 kept the slot, catalog and CDC state"
}

segs() { find "$1" -name '*.seg' | wc -l | tr -d ' '; }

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
        sleep 0.5
    done
}

settled() { test "$(src -c 'select count(*) from pg_replication_slots where active')" = 0; }
setup_rows() { lite "$1/schema/source.db" 'select count(*) from wal_worker_setup'; }
stored_endpos() { lite "$1/schema/source.db" 'select endpos from sentinel where id = 1'; }

# expect <code> <message> <log> <command...>
expect() {
    local want=$1 msg=$2 log=/tmp/${tc}/$3.log rc=0
    shift 3
    timeout -k 5 "${EXPECT_TIMEOUT:-300}" "$@" > "${log}" 2>&1 || rc=$?
    if [ "${rc}" -ne "${want}" ] || ! grep -qF -- "${msg}" "${log}"; then
        cat "${log}"
        fail "want exit ${want} and \"${msg}\", got exit ${rc}: $*"
    fi
    echo "OK exit ${rc}: $*"
}

# run <log> <command...>: the command must exit 0 and must not refuse the
# work directory for its mode
run() {
    local log=/tmp/${tc}/$1.log rc=0
    shift
    timeout -k 5 300 "$@" > "${log}" 2>&1 || rc=$?
    if [ "${rc}" -ne 0 ]; then
        cat "${log}"
        fail "exit ${rc}: $*"
    fi
    if grep -qF -- "${REFUSAL}" "${log}"; then
        grep -F -- "${REFUSAL}" "${log}"
        fail "refused the work directory: $*"
    fi
    echo "OK exit 0: $*"
}

# seed: a table with three rows before the clone.  The clone restores the
# source publication onto the target, and stream cleanup drops it on the
# source only, so the target keeps the one of the case before.
seed() {
    src -c 'drop publication if exists pgcopydb'
    tgt -c 'drop publication if exists pgcopydb'
    src -c 'drop table if exists t, u'
    tgt -c 'drop table if exists t, u'
    src -c 'create table t (id integer primary key, v text)'
    # two WAL workers need two published tables to assign
    src -c 'create table u (id integer primary key)'
    src -c "insert into t select g, 'before' from generate_series(1, 3) g"
    src -c 'insert into u select generate_series(1, 3)'
}

# prefetch <binary> <dir> [workers]: a clone and a prefetch that acknowledges
# three more transactions without applying them.  The snapshot output is
# removed first: a file left behind would end the wait before this snapshot
# exported anything, and the SIGTERM below would interrupt its setup.
# Only clone --follow and follow take --wal-workers, so the worker count of
# the other commands travels in the environment.
prefetch() {
    local bin=$1 dir=$2 workers=${3:-1} snap_pid deadline endpos
    local w=(env "PGCOPYDB_WAL_WORKERS=${workers}")
    rm -f "/tmp/${tc}/snapshot.out"
    "${w[@]}" "${bin}" snapshot --follow --dir "${dir}" \
        > "/tmp/${tc}/snapshot.out" 2> "/tmp/${tc}/snapshot.log" &
    snap_pid=$!
    deadline=$((SECONDS + 120))
    until test -s "/tmp/${tc}/snapshot.out"; do
        kill -0 "${snap_pid}" 2> /dev/null ||
            { cat "/tmp/${tc}/snapshot.log"; fail 'snapshot --follow exited'; }
        test "${SECONDS}" -lt "${deadline}" || fail 'snapshot --follow printed no snapshot'
        sleep 0.2
    done
    run setup "${w[@]}" "${bin}" stream setup --dir "${dir}"
    # the plain clone refuses a worker count: it takes no --follow
    run clone "${bin}" clone --dir "${dir}"
    kill -TERM "${snap_pid}"
    wait "${snap_pid}" || true

    src -c "insert into t select g, 'after' from generate_series(4, 6) g"
    endpos=$(src -c 'select pg_current_wal_insert_lsn()')
    run prefetch "${w[@]}" "${bin}" stream prefetch --resume --endpos "${endpos}" --dir "${dir}"
    # the clone copied rows 1 to 3; the prefetch acknowledged 4 to 6
    # without applying them
    check 'rows on the target after the prefetch' 1,2,3 "$(rows)"
}

# Wait for the snapshot rows before making the first writes that CDC must apply.
follow_two() {
    local bin=$1 dir=$2 pid endpos
    setsid "${bin}" clone --follow --wal-workers 2 --not-consistent --dir "${dir}" \
        > "/tmp/${tc}/clone-follow.log" 2>&1 &
    pid=$!
    until_true 120 'the clone did not copy the snapshot rows' rows_are 1,2,3
    src -c "insert into t select g, 'after' from generate_series(4, 6) g; insert into u select generate_series(4, 6)"
    until_true 120 'the follow did not apply the later rows in both tables' tables_match
    kill -TERM -- "-${pid}" 2> /dev/null || true
    wait "${pid}" || true
    until_true 120 'the replication slots stayed active after the follow stopped' settled
    endpos=$(src -c 'select pg_current_wal_insert_lsn()')
    run set-endpos "${NEW}" stream sentinel set endpos --dir "${dir}" "${endpos}"
}

sentinel_endpos() {
    local dir=$1 want=$2 actual
    test -n "${want}" && test "${want}" != 0/0 || fail 'the fixture has no stored endpos'
    actual=$(timeout -k 5 30 "${NEW}" stream sentinel get --endpos --dir "${dir}" 2> "/tmp/${tc}/sentinel-endpos.log") ||
        fail 'stream sentinel get --endpos failed'
    check 'stream sentinel get prints the stored endpos' "${want}" "${actual}"
}

cleanup() {
    expect 0 'Dropping replication origin' cleanup "${NEW}" stream cleanup --dir "$1"
    local objects
    objects=$(slots)
    check 'slots after cleanup' '' "${objects}"
    objects=$(publications)
    check 'publications after cleanup' "${2:-}" "${objects}"
    objects=$(origins)
    check 'origins after cleanup' '' "${objects}"
}

# resume_to_source <binary> <dir> <tag> [workers]: apply what is in the
# directory and
# everything after it, and end equal to the source
resume_to_source() {
    local bin=$1 dir=$2 tag=$3 workers=${4:-1} endpos
    run "${tag}-apply" "${bin}" stream sentinel set apply --dir "${dir}"
    endpos=$(src -c 'select pg_current_wal_insert_lsn()')
    # --dir comes before the position: getopt stops at the first operand
    run "${tag}-endpos" "${bin}" stream sentinel set endpos --dir "${dir}" "${endpos}"
    run "${tag}" "${bin}" clone --follow --resume --not-consistent \
        --dir "${dir}" --wal-workers "${workers}"
    check "${tag}: the target holds the source rows" "$(source_rows)" "$(rows)"
}

#
# one: a 9d8b660 directory at one worker, read and resumed by this binary
#
one() {
    begin_case one
    local dir=/tmp/one/pgcopydb

    seed
    prefetch "${OLD}" "${dir}"
    record "${dir}" > /tmp/one/record.txt
    check 'setup rows of a 9d8b660 directory' 0 "$(setup_rows "${dir}")"
    check 'segments of a 9d8b660 directory' 0 "$(segs "${dir}")"
    cp -a "${dir}" /tmp/one/copy

    # the read commands of this binary answer on that layout.  They are not
    # held to "nothing changed": list progress opens the catalog read write
    # and records its own timing, which is the behaviour of 9d8b660 too.
    run sentinel-get "${NEW}" stream sentinel get --dir "${dir}"
    run list-progress "${NEW}" list progress --dir "${dir}"

    # the Migration in flight: this binary without a mode resumes it
    resume_to_source "${NEW}" "${dir}" resume

    # the remedy of the refusal works on that layout too
    expect 0 'Dropping replication origin' cleanup "${NEW}" stream cleanup --dir /tmp/one/copy
    check 'objects left after the cleanup' '0|0' \
          "$(src -c "select count(*) from pg_replication_slots where slot_name = 'pgcopydb'")|$(src -c "select count(*) from pg_publication where pubname = 'pgcopydb'")"
    echo "PASS [${tc}]"
}

#
# two: performance refuses the old N-slot layout, which sqlite still resumes.
#
two() {
    begin_case two
    local dir=/tmp/two/pgcopydb before lsn stored decoy

    seed
    follow_two "${OLD}" "${dir}"
    check 'legacy worker count and mode tag' '2|' \
          "$(lite "${dir}/schema/source.db" 'select workers, high_traffic from wal_worker_setup')"
    check 'legacy slots' $'pgcopydb\npgcopydb_w1' "$(slots)"
    check 'legacy publications' \
          "$(src -c "select 'pgcopydb_t' || oid from pg_class where oid in ('t'::regclass, 'u'::regclass) order by 1")" \
          "$(publications)"
    check 'legacy target origins' $'pgcopydb\npgcopydb_w1' "$(origins)"
    stored=$(stored_endpos "${dir}")
    src -c "insert into t select g, 'later' from generate_series(7, 9) g; insert into u select generate_series(7, 9)"
    lsn=$(src -c 'select pg_current_wal_insert_lsn()')
    test "${stored}" != "${lsn}" || fail 'the refusal endpos must differ from the stored endpos'
    before=$(record "${dir}")

    expect 3 "${REFUSAL}it was started with --follow-mode sqlite, and this run uses --follow-mode performance" \
           two-workers env PGCOPYDB_FOLLOW_MODE=performance "${NEW}" clone --follow \
           --resume --not-consistent --dir "${dir}" --wal-workers 2 --endpos "${lsn}"
    frozen 'the refused clone' "${dir}" "${before}"
    expect 3 "${REFUSAL}" catchup env PGCOPYDB_FOLLOW_MODE=performance PGCOPYDB_WAL_WORKERS=2 \
           "${NEW}" stream catchup --resume --dir "${dir}" --endpos "${lsn}"
    frozen 'the refused catchup' "${dir}" "${before}"
    check 'segments after the refused run' 0 "$(segs "${dir}")"

    PGCOPYDB_FOLLOW_MODE=performance sentinel_endpos "${dir}" "${stored}"
    check 'the wrong mode did not apply the later rows' 1,2,3,4,5,6 "$(rows)"
    PGCOPYDB_FOLLOW_MODE=sqlite resume_to_source "${NEW}" "${dir}" resume 2
    tables_match || fail 'the tables differ after the sqlite retry'

    # Only the per-table publications belong to this SQLite setup.
    src -c 'create publication pgcopydb for table t'
    decoy=$(src -c "select oid from pg_publication where pubname = 'pgcopydb'")
    test -n "${decoy}" || fail 'the base publication decoy is missing'
    PGCOPYDB_FOLLOW_MODE=performance cleanup "${dir}" pgcopydb
    check 'cleanup kept the original base publication' "${decoy}" \
          "$(src -c "select oid from pg_publication where pubname = 'pgcopydb'")"
    src -c 'drop publication pgcopydb'
    echo "PASS [${tc}]"
}

#
# nine: the other direction.  A directory this binary wrote without a mode
# carries no tag, so 9d8b660 resumes it.
#
nine() {
    begin_case nine
    local dir=/tmp/nine/pgcopydb

    seed
    prefetch "${NEW}" "${dir}"
    check 'setup rows of a directory written without a mode' 0 "$(setup_rows "${dir}")"
    resume_to_source "${OLD}" "${dir}" resume-old
    expect 0 'Dropping replication origin' cleanup "${OLD}" stream cleanup --dir "${dir}"
    echo "PASS [${tc}]"
}

refuse_commands() {
    local dir=$1 mode=$2 recorded=$3 lsn=$4 before=$5 workers=${6:-1} name args
    local message="${REFUSAL}it was started with --follow-mode ${recorded}, and this run uses --follow-mode ${mode}"

    while IFS='|' read -r name args; do
        # shellcheck disable=SC2086
        expect 3 "${message}" "refused-${name// /-}" \
               env "TMPDIR=${dir%/*}" "PGCOPYDB_FOLLOW_MODE=${mode}" "PGCOPYDB_WAL_WORKERS=${workers}" \
               "${NEW}" ${args} --dir "${dir}"
        frozen "the refused ${name}" "${dir}" "${before}"
    done <<LIST
clone --follow|clone --follow --resume --not-consistent --endpos ${lsn}
follow|follow --resume --not-consistent --endpos ${lsn}
snapshot --follow|snapshot --follow
stream receive|stream receive --resume --endpos ${lsn}
stream prefetch|stream prefetch --resume --endpos ${lsn}
stream catchup|stream catchup --resume --endpos ${lsn}
stream replay|stream replay --resume --endpos ${lsn}
stream apply|stream apply --resume
LIST
}

refuse_parallel_stream() {
    local dir=$1 lsn=$2 before=$3 name args
    local message="${REFUSAL}expected a performance setup with 1 WAL workers, found 2"
    local perf=(env "TMPDIR=${dir%/*}" PGCOPYDB_FOLLOW_MODE=performance PGCOPYDB_WAL_WORKERS=2)

    while IFS='|' read -r name args; do
        # shellcheck disable=SC2086
        EXPECT_TIMEOUT=10 expect 3 "${message}" "parallel-${name// /-}" \
               "${perf[@]}" "${NEW}" ${args} --dir "${dir}"
        frozen "the refused parallel ${name}" "${dir}" "${before}"
    done <<LIST
stream catchup|stream catchup --resume --endpos ${lsn}
stream receive|stream receive --resume --endpos ${lsn}
stream prefetch|stream prefetch --resume --endpos ${lsn}
stream replay|stream replay --resume --endpos ${lsn}
stream apply|stream apply --resume
snapshot --follow|snapshot --follow
LIST

    EXPECT_TIMEOUT=10 expect 3 "${REFUSAL}" parallel-setup "${perf[@]}" "${NEW}" stream setup --dir "${dir}"
    frozen 'the refused parallel setup' "${dir}" "${before}"
    EXPECT_TIMEOUT=10 expect 3 "${REFUSAL}" parallel-stdin-apply "${NEW}" stream apply \
           --follow-mode sqlite --dir "${dir}" - < /dev/null
    frozen 'the refused parallel stdin apply' "${dir}" "${before}"

    for name in receive prefetch catchup replay apply; do
        EXPECT_TIMEOUT=10 expect 3 "${REFUSAL}" "parallel-restart-${name}" \
               "${perf[@]}" "${NEW}" stream "${name}" --restart --dir "${dir}" \
               --target "${PGCOPYDB_TARGET_PGURI}" --endpos "${lsn}"
        frozen "the refused parallel ${name} restart" "${dir}" "${before}"
    done
    EXPECT_TIMEOUT=10 expect 3 "${REFUSAL}" parallel-restart-setup \
           env -u PGCOPYDB_FOLLOW_MODE -u PGCOPYDB_WAL_WORKERS \
           "${NEW}" stream setup --restart --dir "${dir}"
    frozen 'the refused mode-neutral setup restart' "${dir}" "${before}"
    EXPECT_TIMEOUT=10 expect 3 "${REFUSAL}" parallel-restart-stdin \
           "${NEW}" stream apply --follow-mode sqlite --restart --dir "${dir}" - < /dev/null
    frozen 'the refused parallel stdin apply restart' "${dir}" "${before}"

    expect 0 'EXECUTE ' stdout-apply "${perf[@]}" "${NEW}" stream apply --target - --dir "${dir}"
    frozen 'stdout apply' "${dir}" "${before}"
    expect 0 'EXECUTE ' stdout-restart-apply "${perf[@]}" "${NEW}" stream apply \
           --target - --restart --dir "${dir}"
    frozen 'stdout apply with restart' "${dir}" "${before}"
}

workdir_paths() {
    begin_case workdir
    local parent layout tmp xdg top cdc top_inode cdc_inode
    parent=$(mktemp -d "/tmp/${tc}/paths-XXXXXX")
    for layout in distinct alias ancestor descendant; do
        tmp=${parent}/${layout}/tmp
        xdg=${parent}/${layout}/xdg
        case ${layout} in
            alias) mkdir -p "${tmp}"; ln -s "${tmp}" "${xdg}" ;;
            ancestor) tmp=${xdg}/pgcopydb/nested ;;
            descendant) xdg=${tmp}/pgcopydb/nested ;;
        esac
        top=${tmp}/pgcopydb
        cdc=${xdg}/pgcopydb
        mkdir -p "${top}" "${cdc}"
        echo top > "${top}/canary"
        echo cdc > "${cdc}/cdc-canary"
        top_inode=$(stat -c '%d:%i' "${top}")
        cdc_inode=$(stat -c '%d:%i' "${cdc}")
        local paths=(env "TMPDIR=${tmp}" "XDG_DATA_HOME=${xdg}")
        case ${layout} in
            distinct | alias)
                run "${layout}-reset" "${paths[@]}" "${NEW}" list schema --force
                test ! -e "${top}/canary" && test ! -e "${cdc}/cdc-canary" ||
                    fail "${layout} did not reset the old files"
                ;;
            ancestor | descendant)
                expect 12 'external CDC directory overlaps the work directory' \
                       "${layout}-reset" "${paths[@]}" "${NEW}" list schema --force
                run "${layout}-read" "${paths[@]}" "${NEW}" list schema
                check "${layout} work directory canary" top "$(cat "${top}/canary")"
                check "${layout} CDC directory canary" cdc "$(cat "${cdc}/cdc-canary")"
                ;;
        esac
        test -s "${top}/schema/source.db" || fail "${layout} lost the initialized catalog"
        check "${layout} work directory inode" "${top_inode}" "$(stat -c '%d:%i' "${top}")"
        check "${layout} CDC directory inode" "${cdc_inode}" "$(stat -c '%d:%i' "${cdc}")"
    done
    echo "PASS [${tc}]"
}

sqlite_replay_dir() {
    begin_case replaydir
    local dir=/tmp/${tc}/selected default_tmp=/tmp/${tc}/default lsn xid output count commits=0

    seed
    PGCOPYDB_FOLLOW_MODE=sqlite prefetch "${NEW}" "${dir}"
    mkdir -p "${default_tmp}/pgcopydb"
    printf '%s\n' 'keep the default directory' > "${default_tmp}/pgcopydb/canary"

    xid=$(src -c "begin; insert into t values (7, 'replayed'); select txid_current(); commit")
    lsn=$(src -c 'select pg_current_wal_flush_lsn()')
    run enable-replay "${NEW}" stream sentinel set apply --dir "${dir}"
    run replay-dir env "TMPDIR=${default_tmp}" "XDG_DATA_HOME=${default_tmp}/data" PGCOPYDB_FOLLOW_MODE=sqlite \
        "${NEW}" stream replay --resume --endpos "${lsn}" --dir "${dir}"
    check 'replay endpos in the selected catalog' "${lsn}" "$(stored_endpos "${dir}")"
    for output in "${dir}"/cdc/*-output.db; do
        count=$(lite "${output}" "select count(*) from output where action = 'C' and xid = ${xid}")
        commits=$((commits + count))
    done
    check 'replay commit persisted in the selected spool' 1 "${commits}"
    check 'default directory contents' $'./pgcopydb\n./pgcopydb/canary' \
        "$(cd "${default_tmp}" && find . -mindepth 1 | sort)"
    check 'default directory canary' 'keep the default directory' "$(cat "${default_tmp}/pgcopydb/canary")"

    run catchup-dir env PGCOPYDB_FOLLOW_MODE=sqlite \
        "${NEW}" stream catchup --resume --endpos "${lsn}" --dir "${dir}"
    check 'catchup applied the selected spool' "$(source_rows)" "$(rows)"
    cleanup "${dir}"
    echo "PASS [${tc}]"
}

# Every command that receives or applies refuses the legacy layout in performance mode.
refuse() {
    begin_case refuse
    local dir=/tmp/refuse/pgcopydb before lsn

    seed
    prefetch "${OLD}" "${dir}"
    before=$(record "${dir}")
    lsn=$(src -c 'select pg_current_wal_insert_lsn()')
    refuse_commands "${dir}" performance sqlite "${lsn}" "${before}"
    check 'segments after the refused commands' 0 "$(segs "${dir}")"
    PGCOPYDB_FOLLOW_MODE=performance sentinel_endpos "${dir}" "$(stored_endpos "${dir}")"
    PGCOPYDB_FOLLOW_MODE=performance cleanup "${dir}"
    echo "PASS [${tc}]"
}

#
# perfdir: a directory that performance mode wrote is refused by this binary
# without a mode, with the mode line and not with the setup line, and
# 9d8b660 refuses it for its stored setup.
#
perfdir() {
    begin_case "$1"
    local workers=$2 dir=/tmp/${tc}/pgcopydb before lsn stored

    seed
    if [ "${workers}" -eq 1 ]; then
        PGCOPYDB_FOLLOW_MODE=performance prefetch "${NEW}" "${dir}"
    else
        PGCOPYDB_FOLLOW_MODE=performance follow_two "${NEW}" "${dir}"
        check 'performance target origins' $'pgcopydb\npgcopydb_w1' "$(origins)"
    fi
    check 'performance worker count and mode tag' "${workers}|performance" \
          "$(lite "${dir}/schema/source.db" 'select workers, high_traffic from wal_worker_setup')"
    check 'performance slots' pgcopydb "$(slots)"
    check 'performance publications' pgcopydb "$(publications)"
    test "$(segs "${dir}")" -gt 0 || fail 'the performance spool has no segment'
    stored=$(stored_endpos "${dir}")
    src -c "insert into t values (7, 'later')"
    lsn=$(src -c 'select pg_current_wal_insert_lsn()')
    test "${stored}" != "${lsn}" || fail 'the refusal endpos must differ from the stored endpos'
    before=$(record "${dir}")

    refuse_commands "${dir}" sqlite performance "${lsn}" "${before}" "${workers}"
    # The mode refusal must win over the persisted worker setup check.
    grep -qF 'Failed to re-use replication slot' "/tmp/${tc}/refused-clone---follow.log" &&
        fail 'the setup check answered before the mode check'
    expect 6 "it was set up with --wal-workers ${workers} --wal-high-traffic-tables \"performance\"" \
           old-clone "${OLD}" clone --follow --resume --wal-workers "${workers}" \
           --not-consistent --endpos "${lsn}" --dir "${dir}"
    frozen 'the refused 9d8b660 clone' "${dir}" "${before}"
    if [ "${workers}" -gt 1 ]; then
        refuse_parallel_stream "${dir}" "${lsn}" "${before}"
    fi

    sentinel_endpos "${dir}" "${stored}"
    if [ "${workers}" -gt 1 ]; then
        check 'performance cleanup has recorded ownership' 'pgcopydb|pgcopydb|2|1' \
              "$(lite "${dir}/schema/source.db" 'select slot, origin, workers, performance from replication_cleanup where id = 1 and state = 1 and length(source) > 0 and length(target) > 0')"
        src -c "create schema pgcopydb; create table pgcopydb.cleanup_decoy (value text); insert into pgcopydb.cleanup_decoy values ('preserved')"
    fi
    cleanup "${dir}"
    if [ "${workers}" -gt 1 ]; then
        check 'cleanup kept the existing source schema and data' preserved \
              "$(src -c 'select value from pgcopydb.cleanup_decoy')"
        src -c 'drop table pgcopydb.cleanup_decoy; drop schema pgcopydb'
    fi
    echo "PASS [${tc}]"
}

"${NEW}" --version
"${OLD}" --version
"${NEW}" ping

for c in ${CASE:-one two nine perfdir perfdir2 refuse replaydir workdir}; do
    case "${c}" in
        one) one ;;
        two) two ;;
        nine) nine ;;
        refuse) refuse ;;
        perfdir) perfdir perfdir 1 ;;
        perfdir2) perfdir perfdir2 2 ;;
        replaydir) sqlite_replay_dir ;;
        workdir) workdir_paths ;;
        *) fail "unknown case ${c}" ;;
    esac
done
