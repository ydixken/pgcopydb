# shellcheck shell=bash
# Target row locks hold specific source transactions while a peer commits.
# Each case runs on a fresh source database so seq 1 has no previous assignment.
: "${suite:?}"

control_poll() {
    local until=$((SECONDS + ${poll_seconds:-20})) why=$1
    shift
    until "$@"; do
        if (( SECONDS >= until )); then fail "${control}: did not observe ${why}"; fi
        sleep 0.05
    done
}

source_write() { q "${control_src}" "$1" > /dev/null; }
control_target() { q "${control_tgt}" "$1"; }
control_value() { [[ $(control_target "$1") == "$2" ]]; }

lock_gate() {
    local gate=$1
    PGAPPNAME="hold_gate_${gate}" psql -Xq -v ON_ERROR_STOP=1 -d "${control_tgt}" \
        -c "begin; select id from d_gate where id = ${gate} for update; select pg_sleep(300)" \
        > "${dir}/hold-${gate}.log" 2>&1 &
    holder[gate]=$!
    control_poll "gate ${gate} locked" control_value \
        "select count(*) from pg_stat_activity where application_name = 'hold_gate_${gate}' and wait_event = 'PgSleep'" 1
}

blocked_on_gate() {
    control_value "select count(*) from pg_stat_activity a join pg_stat_activity h
        on h.pid = any(pg_blocking_pids(a.pid)) where h.application_name = 'hold_gate_$1'" 1
}

release_gate() {
    local gate=$1
    control_target "select pg_terminate_backend(pid) from pg_stat_activity
        where application_name = 'hold_gate_${gate}' and datname = current_database()" > /dev/null
    wait "${holder[$gate]}" || true
    holder[gate]=''
}

control_follow() {
    setsid env PGCOPYDB_SOURCE_PGURI="${control_src}" PGCOPYDB_TARGET_PGURI="${control_tgt}" \
        PGCOPYDB_APPLY_GROUP_TXNS=1 pgcopydb follow --resume --not-consistent --dir "${dir}/work" \
        --follow-mode performance --plugin pgoutput --wal-workers 2 --origin "${slot}" \
        --slot-name "${slot}" --endpos 'FFF/FFFFFFFF' > "${dir}/follow-$1.log" 2>&1 &
    follow_pid=$!
    log=${dir}/follow-$1.log
}

stop_at_current() {
    local rc=0 last
    last=$(q "${control_src}" 'select pg_current_wal_flush_lsn()')
    env PGCOPYDB_SOURCE_PGURI="${control_src}" PGCOPYDB_TARGET_PGURI="${control_tgt}" \
        pgcopydb stream sentinel set endpos --dir "${dir}/work" "${last}" > /dev/null
    local poll_seconds=120
    control_poll 'finite follow exit' follow_exited
    wait "${follow_pid}" || rc=$?
    follow_pid=''
    [[ ${rc} == 0 ]] || fail "${control}: follow failed unexpectedly with ${rc}"
}

follow_exited() { ! kill -0 "${follow_pid}" 2>/dev/null; }

# Assignment's wire header is 19 bytes; each wait adds nine to a 27-byte record.
# Reading the actual worker catches a changed scheduler or missing workload.
worker_of() {
    local seq=$1 field=${2:-worker} asg offset=0 actual byte high low size length
    local -a bytes files
    shopt -s nullglob
    files=("${dir}/work/cdc/"*.asg)
    [[ ${#files[@]} == 1 ]] || return 1
    asg=${files[0]}
    while read -ra bytes <<< "$(od -An -v -tu1 -j "$offset" -N 19 "$asg" | xargs)" && [[ ${#bytes[@]} == 19 ]]; do
        length=$((27 + 9 * bytes[18]))
        size=$(wc -c < "$asg")
        (( size >= offset + length )) || return 1
        actual=0
        for byte in "${bytes[@]:0:8}"; do actual=$((actual * 256 + byte)); done
        if [[ $actual == "$seq" ]]; then
            if [[ $field == worker ]]; then
                echo "${bytes[16]}"
            else
                high=0; low=0
                for byte in "${bytes[@]:8:4}"; do high=$((high * 256 + byte)); done
                for byte in "${bytes[@]:12:4}"; do low=$((low * 256 + byte)); done
                printf '%X/%X\n' "$high" "$low"
            fi
            return 0
        fi
        offset=$((offset + length))
    done
    return 1
}

assigned() { [[ $(worker_of "$1") == "$2" ]]; }
checkpoint() { sqlite3 -readonly -init /dev/null -batch -noheader -list -cmd '.timeout 2000' "${dir}/work/schema/source.db" 'select replay_lsn from sentinel'; }
checkpoint_covers() { [[ $(q "${control_src}" "select '$(checkpoint)'::pg_lsn >= '$1'::pg_lsn") == t ]]; }

# Keep the independent row set keyed so the target has no hidden row order.
# A second unique key on d_claim orders releases before a different primary key claims it.
run_control() {
    local control=$1 dir=${TMPROOT}/control-$1 db=diff_ctrl_$1 slot=diff_$1
    local control_src=${SRC%/*}/${db} control_tgt=${ADMIN%/*}/${db}
    local seed=41 log ready left_cut right_cut fourth_cut who backend
    holder=('' '')
    case ${control} in dependencies | progress | recovery) ;; *) fail "unknown differential scenario ${control}" ;; esac
    mkdir "${dir}"
    q "${SRC}" "create database ${db}"; q "${ADMIN}" "create database ${db}"
    psql -Xq -v ON_ERROR_STOP=1 -d "${control_src}" -f "${suite}/schema.sql"
    generate_clients "${control_src}" "${dir}"
    source_write "create table d_gate(id integer primary key, n int); insert into d_gate values (0,0),(1,0);
        create table d_claim(id int primary key, token int unique); insert into d_claim values (1,${seed});
        create table d_lag(id int primary key, n int); create table d_peer(id int primary key)"
    ready=$(q "${control_src}" 'select pg_current_wal_flush_lsn()')
    timeout 90s env PGCOPYDB_SOURCE_PGURI="${control_src}" PGCOPYDB_TARGET_PGURI="${control_tgt}" \
        pgcopydb clone --follow --filters "${FILTERS}" --dir "${dir}/work" --wal-workers 2 --follow-mode performance --plugin pgoutput \
        --slot-name "${slot}" --origin "${slot}" --endpos "${ready}" > "${dir}/clone.log" 2>&1 ||
        fail "${control}: clone failed"
    lock_gate 0
    if [[ ${control} != progress ]]; then lock_gate 1; fi
    control_follow before
    source_write 'update d_gate set n = 1 where id = 0'
    control_poll 'first transaction assigned to worker 0' assigned 1 0
    control_poll 'worker 0 blocked on first gate' blocked_on_gate 0
    left_cut=$(worker_of 1 endlsn)
    if [[ ${control} == progress ]]; then
        apply_workload
        local deadline=$((SECONDS + 2))
        while (( SECONDS <= deadline )); do
            if checkpoint_covers "${left_cut}" && control_value 'select n from d_gate where id=0' 0; then
                fail "seed ${seed} d_gate: progress published before the target commit"
            fi
            sleep 0.05
        done
        release_gate 0
    else
        exercise_peer
    fi
    stop_at_current
    if [[ ${control} == recovery ]] && ! control_value 'select n from d_lag where id=1' 2; then
        fail 'recovery: finished target changed the already verified d_lag row'
    fi
    sums "${control_src}" > "${dir}/source.txt"
    sums "${control_tgt}" > "${dir}/target.txt"
    diff -u "${dir}/source.txt" "${dir}/target.txt" || fail "${control}: final target table sums differ"
    verify_compare "${control_src}" "${control_tgt}" "${dir}" "${dir}/source.txt" \
        env PGCOPYDB_SOURCE_PGURI="${control_src}" PGCOPYDB_TARGET_PGURI="${control_tgt}" \
        pgcopydb compare data --dir "${dir}/work" --json
    env PGCOPYDB_SOURCE_PGURI="${control_src}" PGCOPYDB_TARGET_PGURI="${control_tgt}" \
        pgcopydb stream cleanup --dir "${dir}/work" --slot-name "${slot}" --origin "${slot}" > "${dir}/cleanup.log" 2>&1
    echo "PASS: seed ${seed} ${control}"
}

apply_workload() {
    start_clients "${control_src}" "${dir}"
    finish_clients "${control_src}"
}

exercise_peer() {
    local peer_cut update_origin stored
    source_write 'update d_gate set n = 1 where id = 1; delete from d_claim where id = 1; insert into d_lag values (1,1)'
    control_poll 'pending transaction assigned to worker 1' assigned 2 1
    control_poll 'worker 1 blocked on second gate' blocked_on_gate 1
    right_cut=$(worker_of 2 endlsn)
    if [[ ${control} == dependencies ]]; then
        # A tie between the writers of d_gate(0) and d_claim goes to worker zero.
        source_write "update d_gate set n = 2 where id = 0; insert into d_claim values (2, ${seed})"
        control_poll 'claim assigned to worker 0' assigned 3 0
        apply_workload
        release_gate 0
        control_poll 'first worker reached its commit or a target unique violation' \
            dep_committed_or_conflict
        # The released worker can issue the re-claim while the release still waits on gate 1.
        # A 23505 on d_claim is the precise failure of this safety property.
        local deadline=$((SECONDS + 2))
        while (( SECONDS <= deadline )); do
            if claim_conflict; then
                release_gate 1
                control_poll 'failed worker to stop its supervisor' follow_exited
                local rc=0
                wait "${follow_pid}" || rc=$?
                follow_pid=''
                (( rc != 0 )) || fail 'supervisor reported success after a worker failed'
                grep -Eq 'Single-slot apply process [0-9]+ exited early' "${log}" ||
                    fail 'the failed worker did not reach the supervisor'
                fail "seed ${seed} d_claim: claim preceded the release"
            fi
            sleep 0.05
        done
        release_gate 1
    else
        release_gate 0
        control_poll 'first committed row' control_value 'select n from d_gate where id=0' 1
        source_write "insert into d_peer values (${seed})"
        control_poll 'later peer assignment' assigned 3 0
        peer_cut=$(worker_of 3 endlsn)
        control_poll 'later peer commit' control_value 'select count(*) from d_peer' 1
        control_poll 'checkpoint published the first commit' checkpoint_covers "${left_cut}"
        local deadline=$((SECONDS + 2)) crossed=false
        while (( SECONDS <= deadline )); do
            if checkpoint_covers "${right_cut}" && control_value 'select count(*) from d_lag' 0; then
                crossed=true
                break
            fi
            sleep 0.05
        done
        backend=$(control_target "select a.pid from pg_stat_activity a join pg_stat_activity h
            on h.pid = any(pg_blocking_pids(a.pid)) where h.application_name = 'hold_gate_1'")
        [[ $backend =~ ^[0-9]+$ ]] || fail 'lost the pending worker backend before the kill'
        kill -KILL -- "-${follow_pid}"
        wait "${follow_pid}" 2>/dev/null || true
        follow_pid=''
        # A backend in a lock wait can outlive its disconnected client.
        control_target "select pg_terminate_backend(pid) from pg_stat_activity where pid = ${backend}
            and datname = current_database()" > /dev/null
        control_poll 'old backend rolled back' control_value "select count(*) from pg_stat_activity where pid=${backend}" 0
        control_poll 'dead receive released the slot' slot_inactive
        # A newly assigned UPDATE must follow the pending INSERT on worker one.
        source_write 'update d_lag set n = 2 where id = 1'
        apply_workload
        if [[ ${crossed} == true ]]; then fail "seed ${seed} d_lag: watermark crossed an unapplied row"; fi
        control_follow after
        control_poll 'restarted worker blocked on its saved transaction' blocked_on_gate 1
        control_poll 'new assignment after the kill' fourth_assigned
        who=$(worker_of 4)
        fourth_cut=$(worker_of 4 endlsn)
        case ${who} in
            0)
                update_origin=${slot}
                control_poll 'worker zero committed the later update' origin_covers "${update_origin}" "${fourth_cut}"
                control_value 'select count(*) from d_lag where id=1' 0 ||
                    fail 'recovery: the pending insert was visible before its gate opened'
                ;;
            1) update_origin=${slot}_w1 ;;
            *) fail "recovery: invalid owner of the post-restart update: ${who}" ;;
        esac
        release_gate 1
        # Lowering endpos restarts follow and can detect a bad assignment again.
        # Observe the committed contents as soon as both original owners and the update have settled.
        control_poll 'first worker covered its peer insert' origin_covers "${slot}" "${peer_cut}"
        control_poll 'second worker covered its original insert' origin_covers "${slot}_w1" "${right_cut}"
        control_poll 'assigned worker covered the later update' origin_covers "${update_origin}" "${fourth_cut}"
        if ! control_value "select count(*) from d_peer where id=${seed}" 1 ||
           ! control_value 'select n from d_gate where id=1' 1; then
            fail 'recovery: target lacks the committed peer or original transaction'
        fi
        [[ $(q "${control_src}" 'select n from d_lag where id=1') == 2 ]] ||
            fail 'recovery: source update did not commit'
        stored=$(control_target 'select n from d_lag where id=1') || fail 'recovery: failed to query d_lag'
        if [[ ${who} == 0 && ${stored} == 1 ]]; then
            fail "seed ${seed} d_lag: reassignment lost the post-restart update"
        fi
        [[ ${stored} == 2 ]] || fail "recovery: unexpected settled value for d_lag: ${stored}"
    fi
}

claim_conflict() {
    grep -Eq '\[TARGET [0-9]+\] \[23505\] ERROR: +duplicate key value violates unique constraint "d_claim_token_key"' "${log}"
}

dep_committed_or_conflict() {
    control_value 'select n from d_gate where id=0' 1 || claim_conflict
}
slot_inactive() { [[ $(q "${control_src}" "select not active from pg_replication_slots where slot_name='${slot}'") == t ]]; }
fourth_assigned() { worker_of 4 >/dev/null; }
origin_covers() {
    control_value "select pg_replication_origin_progress(roname, true) >= '$2'::pg_lsn
                   from pg_replication_origin where roname='$1'" t
}
