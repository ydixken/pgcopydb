# shellcheck shell=bash

bootstrap_wait() {
    local why=$1 deadline=$((SECONDS + 25))
    shift
    until "$@"; do
        if (( SECONDS >= deadline )) || ! kill -0 "${pid}" 2>/dev/null; then
            cat "${log}" >&2
            echo "FAIL: bootstrap did not reach ${why}" >&2
            return 1
        fi
        sleep 0.1
    done
}

bootstrap_slot_ready() {
    [[ $(sql "${SRC:?}" -c "select count(*) from pg_replication_slots s
        join pg_stat_activity a on a.pid=s.active_pid where s.slot_name='${slot}'
        and a.query like 'START_REPLICATION%'") == 1 ]]
}

bootstrap_positions() {
    check "$1 kept both origin positions" t \
        "$(sql "${TGT:?}" -c "select count(*)=2 and bool_and(pg_replication_origin_progress(roname,true)='${start}'::pg_lsn)
                        from pg_replication_origin where roname in ('${slot}','${slot}_w1')")"
    check "$1 kept the source confirmation at the slot start" "${start}" \
        "$(sql "${SRC:?}" -c "select confirmed_flush_lsn from pg_replication_slots where slot_name='${slot}'")"
}

bootstrap_case() (
    local result=$1 id=$2 slot=bootstrap_$1 dir log pid='' rc xid start end indexed held
    dir=$(mktemp -d)
    log=${dir}/initial.log
    local -a args=(--dir "${dir}" --follow-mode performance --plugin pgoutput
                   --wal-workers 2 --slot-name "${slot}" --origin "${slot}")
    trap 'if [[ -n ${pid} ]]; then kill -TERM "${pid}" 2>/dev/null || true; wait "${pid}" 2>/dev/null || true; fi' EXIT
    timeout 90s pgcopydb follow "${args[@]}" >"${log}" 2>&1 &
    pid=$!
    bootstrap_wait 'the initial walsender' bootstrap_slot_ready
    kill -TERM "${pid}"
    wait "${pid}" || true
    pid=
    wait_slots_inactive
    start=$(sql "${SRC}" -c "select confirmed_flush_lsn from pg_replication_slots where slot_name='${slot}'")
    check 'bootstrap starts at the slot creation point' "${start}|0|0/0" \
        "$(sqlite3 -readonly -init /dev/null -noheader "${dir}/schema/source.db" 'select startpos,apply,replay_lsn from sentinel where id=1')"

    xid=$(sql "${SRC}" -c "insert into bootstrap_probe values (${id}) returning xmin::text")
    end=$(sql "${SRC}" -c 'select pg_current_wal_flush_lsn()')
    sql "${SRC}" -c "select pg_logical_emit_message(false,'bootstrap_probe','after cut')" >/dev/null
    log=${dir}/resume.log
    timeout 90s pgcopydb follow --resume --not-consistent "${args[@]}" --endpos "${end}" >"${log}" 2>&1 &
    pid=$!
    bootstrap_wait 'durable receive with apply disabled' grep -qF 'pipeline_state_end: receive done at' "${log}"
    indexed=$(pgcopydb list spool --dir "${dir}" --json | jq -er --arg xid "${xid}" \
        '[.[] | select((.xid|tostring) == $xid)] | if length == 1 then .[0].end_lsn else empty end')
    check 'disabled apply retained the indexed transaction after the slot start' t \
        "$(sql "${SRC}" -c "select '${indexed}'::pg_lsn between '${start}'::pg_lsn + 1 and '${end}'::pg_lsn")"
    bootstrap_positions 'disabled apply'
    held='select replay_lsn,hex(required_origins) from sentinel where id=1'
    check 'disabled apply kept the initial checkpoint' '0/0|' "$(sqlite3 -readonly -init /dev/null -noheader "${dir}/schema/source.db" "${held}")"
    check 'disabled apply wrote no target row' 0 "$(sql "${TGT}" -c "select count(*) from bootstrap_probe where id=${id}")"

    if [[ ${result} == lost ]]; then
        # The worker's metadata connection has the same application name.
        local worker origin_session="from pg_stat_activity where datname=current_database()
                and application_name ~ '^pgcopydb\\[[0-9]+\\] follow apply 1$'
                and state='idle' and query like 'select pg_replication_origin_progress(%'"
        worker=$(sql "${TGT}" -c "select pid ${origin_session}")
        [[ ${worker} =~ ^[0-9]+$ ]]
        check 'the acquired fixture origin session disconnected' t \
            "$(sql "${TGT}" -c "select pg_terminate_backend(pid,5000) ${origin_session} and pid=${worker}")"
    fi
    pgcopydb stream sentinel set apply --dir "${dir}"
    rc=0
    wait "${pid}" || rc=$?
    pid=
    if [[ ${result} == lost ]]; then
        check 'lost origin refused startup' 12 "${rc}"
        grep -qF "Could not verify the held replication origin \"${slot}_w1\"" "${log}" || { cat "${log}"; return 1; }
        bootstrap_positions 'refusal'
        check 'refusal kept W and both floors' '0/0|' "$(sqlite3 -readonly -init /dev/null -noheader "${dir}/schema/source.db" "${held}")"
        check 'refusal kept the target unchanged' 0 "$(sql "${TGT}" -c "select count(*) from bootstrap_probe where id=${id}")"
    else
        check 'validated bootstrap reached endpos' 0 "${rc}"
        check 'bootstrap applied its committed row' 1 "$(sql "${TGT}" -c "select count(*) from bootstrap_probe where id=${id}")"
        check 'both workers finished' t "$(sql "${TGT}" -c "select count(*)=2 and bool_and(pg_replication_origin_progress(roname,true)>='${end}'::pg_lsn)
                    from pg_replication_origin where roname in ('${slot}','${slot}_w1')")"
    fi
    pgcopydb stream cleanup --dir "${dir}" --slot-name "${slot}" --origin "${slot}"
)

test_bootstrap_prefetch() {
    sql "${SRC:?}" -c 'create table bootstrap_probe(id int primary key)'
    sql "${TGT:?}" -c 'create table bootstrap_probe(id int primary key)'
    bootstrap_case healthy 1
    bootstrap_case lost 2
    sql "${SRC}" -c 'drop table bootstrap_probe'
    sql "${TGT}" -c 'drop table bootstrap_probe'
}
