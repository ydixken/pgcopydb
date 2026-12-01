# Run these cases through the supervisor that owns both workers.
parallel_db() {
    sqlite3 -readonly -init /dev/null -batch -noheader "${work}/schema/source.db" "$1"
}

parallel_process() {
    pgrep -f "^pgcopydb: follow $1( |$)"
}

parallel_ready() {
    parallel_process 'apply 0' && parallel_process 'apply 1' && parallel_process dispatch &&
        tgt -c 'select 1 from cr.acct limit 1' | grep -qx 1 &&
        [[ $(parallel_db 'select apply from sentinel') = 1 ]]
}

parallel_seed() {
    setup_databases
    work=${TMPDIR}/work
    spool=${work}/cdc
    setsid pgcopydb clone --follow --wal-workers 2 --dir "${work}" --debug \
        > "${TMPDIR}/parallel.log" 2>&1 &
    pid=$!
    poll 'the two-worker clone to enable apply' parallel_ready
}

# Wait for GDB to install the breakpoint before the source transaction begins.
parallel_break() {
    local process=$1 breakpoint=$2
    shift 2
    local armed=${TMPDIR}/gdb-armed
    rm -f "${armed}"
    timeout 60s sudo -n gdb -q -nx -batch -p "${process}" \
        -ex 'set pagination off' -ex 'set confirm off' -ex 'set may-call-functions off' \
        -ex "break ${breakpoint}" -ex "shell touch ${armed}" -ex continue \
        -ex 'echo CRASH-POINT-HIT\n' "$@" > "${TMPDIR}/gdb.log" 2>&1 &
    gdb_pid=$!
    poll "GDB to arm ${breakpoint}" test -e "${armed}"
}

parallel_hit() {
    local rc=0
    wait "${gdb_pid}" || rc=$?
    gdb_pid=
    [[ ${rc} = 0 ]] && grep -qx 'CRASH-POINT-HIT' "${TMPDIR}/gdb.log" ||
        fail "GDB failed to reach $1 (exit ${rc})"
    grep -Eq "Breakpoint [0-9]+, .*\b${1} *\(" "${TMPDIR}/gdb.log" ||
        fail "GDB stopped outside $1"
    if grep -Eq 'No symbol |Cannot access memory|No breakpoint|not being run|Error in sourced' "${TMPDIR}/gdb.log"; then
        fail "GDB command failed at $1"
    fi
}

parallel_slot() {
    src -c "select slot_name || '|' || plugin || '|' || confirmed_flush_lsn
            from pg_replication_slots where slot_name = '${S}'"
}

parallel_origins() {
    tgt -c "select roname || '|' || pg_replication_origin_progress(roname, true)
            from pg_replication_origin where roname in ('${S}', '${S}_w1') order by roname"
}

parallel_finish() {
    local end=$1
    pgcopydb stream sentinel set endpos --dir "${work}" "${end}" > /dev/null
    parallel_wait_finish "${end}"
}

parallel_wait_finish() {
    local end=$1 rc=0
    poll 'the supervisor to finish at endpos' parallel_exited
    wait "${pid}" || rc=$?
    pid=
    [[ ${rc} = 0 ]] || fail "parallel follow exited ${rc} at endpos"
    settled 'a parallel finish'
    wait_slots_inactive
    check 'both worker origins reached the ending position' t \
        "$(tgt -c "select count(*) = 2 and bool_and(pg_replication_origin_progress(roname, true) >= '${end}'::pg_lsn)
                   from pg_replication_origin where roname in ('${S}', '${S}_w1')")"
    local start flush
    start=$(parallel_db 'select startpos from sentinel')
    flush=$(parallel_db 'select flush_lsn from sentinel')
    check 'the inactive source slot stays within the durable receive interval' t \
        "$(src -c "select count(*) = 1 and bool_and(plugin = 'pgoutput' and not active
                   and confirmed_flush_lsn between '${start}'::pg_lsn and '${flush}'::pg_lsn)
                   from pg_replication_slots where slot_name = '${S}'")"
    check 'keyed and keyless contents after parallel finish' "$(counts src "${tables} cr.late")" "$(counts tgt "${tables} cr.late")"
}

parallel_exited() {
    ! kill -0 "${pid}" 2> /dev/null
}

parallel_inserted() {
    [[ $(tgt -c "select count(*) from cr.evt where id = $1") = 1 ]]
}

parallel_workload() {
    src <<'SQL' > /dev/null
select format('insert into cr.late values (%s, repeat(md5(%L), 150))', i, i::text)
  from generate_series(1, 28) i
\gexec
SQL
}

case_restore() {
    local start xid record seg endlsn owner peer end before progress slot rc=0 floor k
    parallel_seed
    start=$(parallel_db 'select startpos from sentinel where id = 1')
    xid=$(src -c "insert into cr.evt values (99999, 'restore-loss') returning xmin::text")
    poll 'the target to receive the row that will be restored away' parallel_inserted 99999
    record=$(pgcopydb list spool --dir "${work}" --json | jq -er --arg xid "${xid}" \
        '[.[] | select((.xid|tostring) == $xid)] | if length == 1 then .[0] | [.segment,.end_lsn] | @tsv else empty end')
    read -r seg endlsn <<< "${record}"
    owner=$(tgt -c "select roname from pg_replication_origin where roname in ('${S}','${S}_w1')
                    and pg_replication_origin_progress(roname, true) = '${endlsn}'::pg_lsn")
    case "${owner}" in
        "${S}") k=0; peer=${S}_w1 ;;
        "${S}_w1") k=1; peer=${S} ;;
        *) fail 'the victim transaction has exactly one assigned worker' ;;
    esac
    for suffix in seg idx asg; do
        test -s "${spool}/${seg}.${suffix}" || fail "missing original ${suffix} for the victim transaction"
    done

    # The public follow command fixes the segment limit at 1 GiB.
    parallel_break "$(parallel_process receive)" spool_writer_message -ex 'set var writer->maxSegmentSize=8192' -ex detach
    parallel_workload
    parallel_hit spool_writer_message
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    parallel_finish "${end}"
    pgcopydb stream prune --dir "${work}" > "${TMPDIR}/prune.log" 2>&1
    for suffix in seg idx asg; do
        [[ ! -e ${spool}/${seg}.${suffix} ]] || fail "production prune retained the victim's ${suffix}"
    done
    floor=$(parallel_db "select substr(hex(required_origins), 1 + ${k} * 16, 16) from sentinel where id=1")
    [[ ${#floor} = 16 ]] || fail 'missing persisted worker floor'
    floor="${floor:0:8}/${floor:8}"
    check 'the lost assignment is covered by the saved floor' t \
        "$(src -c "select '${start}'::pg_lsn < '${endlsn}'::pg_lsn and '${endlsn}'::pg_lsn <= '${floor}'::pg_lsn")"
    check 'the peer survived at or above the checkpoint' t \
        "$(tgt -c "select pg_replication_origin_progress('${peer}', true) >= '$(parallel_db 'select replay_lsn from sentinel')'::pg_lsn")"
    tgt -c "delete from cr.evt where id=99999" \
        -c "select pg_replication_origin_advance('${owner}', '${start}')" > /dev/null
    before=$(parallel_db 'select replay_lsn,endpos,hex(required_origins),hex(finish_gap) from sentinel')
    progress=$(parallel_origins)
    slot=$(parallel_slot)
    src -c "insert into cr.evt values (100000, 'after-restore')" > /dev/null
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    timeout 45s pgcopydb follow --resume --not-consistent --dir "${work}" --wal-workers 2 --endpos "${end}" \
        > "${TMPDIR}/restore.log" 2>&1 || rc=$?
    if [[ ${rc} = 0 ]]; then
        [[ $(tgt -c 'select count(*) from cr.evt where id=99999') = 0 ]] ||
            fail 'the restore control unexpectedly reconstructed a pruned row'
        echo 'FAIL: parallel restore accepted an origin below its pruned assignment floor' >&2
        exit 1
    fi
    [[ ${rc} = 3 ]] && grep -qF "below its checkpoint floor" "${TMPDIR}/restore.log" ||
        fail "missing per-worker restore refusal (exit ${rc})"
    check 'restore refusal kept the complete checkpoint' "${before}" "$(parallel_db 'select replay_lsn,endpos,hex(required_origins),hex(finish_gap) from sentinel')"
    check 'restore refusal kept both origins' "${progress}" "$(parallel_origins)"
    check 'restore refusal kept the slot' "${slot}" "$(parallel_slot)"
    check 'restore refusal wrote no later target row' 0 "$(tgt -c 'select count(*) from cr.evt where id=100000')"
    settled 'the refused parallel restore'
    pgcopydb stream cleanup --dir "${work}" > "${TMPDIR}/cleanup.log" 2>&1
}

parallel_crashed() {
    local rc=0
    poll 'the supervisor to exit after the crash' parallel_exited
    wait "${pid}" || rc=$?
    pid=
    [[ ${rc} != 0 ]] || fail 'the supervisor reported success after its child crashed'
    settled 'a killed parallel role'
    wait_slots_inactive
}

parallel_resume() {
    local end=$1
    setsid pgcopydb follow --resume --not-consistent --dir "${work}" --wal-workers 2 --endpos "${end}" --debug \
        > "${TMPDIR}/resume.log" 2>&1 &
    pid=$!
    parallel_wait_finish "${end}"
    grep -qF '2 WAL workers reached endpos' "${TMPDIR}/resume.log" ||
        fail 'the resumed supervisor did not certify completion'
    pgcopydb stream cleanup --dir "${work}" > "${TMPDIR}/cleanup.log" 2>&1
}

parallel_held() {
    local process=$1 breakpoint=$2
    shift 2
    rm -f "${TMPDIR}/point-hit" "${TMPDIR}/point-go"
    parallel_break "${process}" "${breakpoint}" "$@" \
        -ex "shell touch ${TMPDIR}/point-hit; while ! test -e ${TMPDIR}/point-go; do sleep 0.05; done" \
        -ex kill
}

parallel_release() {
    touch "${TMPDIR}/point-go"
    parallel_hit "$1"
    parallel_crashed
}

parallel_row() {
    src -c "insert into cr.evt values ($1, 'crash')" > /dev/null
}

# A new .asg may disappear until the dispatcher syncs its directory entry.
# An existing .asg may lose only the suffix after the last successful file sync.
assignment_power() {
    local point=$1 survival=$2 end before seq published path durable=0
    parallel_seed
    local dispatcher
    dispatcher=$(parallel_process dispatch)
    local condition='dispatch_sync if !directory'
    local -a commands=()
    if [[ ${point} = before-directory || ${point} = after-directory ]]; then
        condition='dispatch_sync if directory'
    fi
    if [[ ${point} = after-directory ]]; then
        commands+=(-ex finish)
    fi
    if [[ ${point} = before-file || ${point} = before-directory ]]; then
        commands+=(-ex 'printf "PUBLISHED %llu\n", options->shared->assignedSeq')
    fi
    shopt -s nullglob
    local -a old=("${spool}"/*.asg)
    shopt -u nullglob
    if (( ${#old[@]} > 0 )); then
        [[ ${#old[@]} = 1 && ${point} = before-file ]] ||
            fail 'directory durability needs a newly created assignment file'
        durable=$(stat -c %s "${old[0]}")
    fi
    parallel_held "${dispatcher}" "${condition}" "${commands[@]}"
    parallel_row 7001
    poll 'the dispatcher at the requested assignment sync' test -e "${TMPDIR}/point-hit"
    path=$(pgcopydb list spool --dir "${work}" --json | jq -er '.[-1].segment')
    seq=$(pgcopydb list spool --dir "${work}" --json | jq -er '.[-1].seq')
    path=${spool}/${path}.asg
    test -s "${path}" || fail 'no written assignment record at the sync boundary'
    if [[ ${point} = before-file || ${point} = before-directory ]]; then
        published=$(awk '$1=="PUBLISHED" {print $2}' "${TMPDIR}/gdb.log")
        [[ ${published} =~ ^[0-9]+$ ]] || fail 'missing shared assignment publication position'
        if (( published >= seq )); then
            poll 'the mutant to commit the unpublished keyless transaction' parallel_inserted 7001
            parallel_release dispatch_sync
            if (( durable == 0 )); then rm "${path}"; else truncate -s "${durable}" "${path}"; fi
            [[ $(tgt -c 'select count(*) from cr.evt where id=7001') = 1 ]] ||
                fail 'missing applied row after the simulated assignment power loss'
            echo 'FAIL: worker committed a transaction whose unsynced assignment disappeared' >&2
            exit 1
        fi
    fi
    check 'the worker did not consume an unpublished assignment' 0 \
        "$(tgt -c 'select count(*) from cr.evt where id=7001')"
    before=$(parallel_slot)
    parallel_release dispatch_sync
    check 'killing the dispatcher did not rewind the confirmed slot' "${before}" "$(parallel_slot)"
    cut_to_last_sync "${TMPDIR}/parallel.log"
    if [[ ${survival} = lost ]]; then
        if (( durable == 0 )); then rm "${path}"; else truncate -s "${durable}" "${path}"; fi
    else
        test -s "${path}" || fail 'the synced assignment disappeared during the power cut'
    fi
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    parallel_resume "${end}"
}

case_asg_unsynced() { assignment_power before-file lost; }
case_asg_nodir() { assignment_power before-directory lost; }
case_asg_nodir_kept() { assignment_power before-directory kept; }
case_asg_durable() { assignment_power after-directory kept; }

parallel_txns() {
    src <<'SQL' > /dev/null
select format('insert into cr.evt values (%s, %L)', 8100+i, 'peer')
from generate_series(1, 12) i
\gexec
select format('update cr.acct set balance = balance + 1 where id = %s', i)
from generate_series(1, 12) i
\gexec
SQL
}

parallel_role_crash() {
    local role=$1 breakpoint=$2 workload=$3 end
    shift 3
    parallel_seed
    parallel_break "$(parallel_process "${role}")" "${breakpoint}" "$@" -ex kill
    "${workload}"
    parallel_hit "${breakpoint%% *}"
    parallel_crashed
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    parallel_resume "${end}"
}

parallel_truncate() {
    src -c 'truncate cr.evt' -c "insert into cr.evt values(7712,'after truncate')" > /dev/null
}

case_truncate() {
    parallel_role_crash dispatch 'dispatch_append if record->barrier' parallel_truncate
}

case_before_commit() {
    parallel_role_crash 'apply 0' pgsql_replication_origin_xact_commit parallel_txns
}

case_after_commit() {
    parallel_role_crash 'apply 0' pgsql_replication_origin_xact_commit parallel_txns -ex finish
}

case_before_w() {
    local supervisor end
    parallel_seed
    supervisor=$(pgrep -f '^pgcopydb: follow$')
    parallel_break "${supervisor}" 'sentinel_store_checkpoint if checkpoint->lowWaterMark != 0' -ex kill
    parallel_txns
    parallel_hit sentinel_store_checkpoint
    # The supervisor itself was the victim. Stop any orphaned receive promptly.
    kill -KILL -- "-${pid}" 2> /dev/null || true
    parallel_crashed
    end=$(src -c 'select pg_current_wal_flush_lsn()')
    parallel_resume "${end}"
}
