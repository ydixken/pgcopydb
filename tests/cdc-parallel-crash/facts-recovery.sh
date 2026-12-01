# shellcheck shell=bash

fact_spool_record() {
    pgcopydb list spool --dir "${work:?}" --json | jq -er --arg xid "$1" '
        [.[] | select((.xid | tostring) == $xid)]
        | if length == 1 then .[0] | [.segment, .seq, .end_lsn] | @tsv else empty end'
}

fact_checkpointed() {
    local replay
    replay=$(parallel_db 'select replay_lsn from sentinel where id=1') || return 1
    lsn_ge "${replay}" "$1"
}

fact_value() {
    [[ $(tgt -c 'select balance from cr.acct where id=1') = "$1" ]]
}

# Read one complete assignment at the old end of the file. The resume can append others.
fact_barrier_size() {
    local path=$1 offset=$2 seq=$3 end=$4 header expected length actual
    local -a bytes
    header=$(od -An -v -t u1 -j "${offset}" -N 19 "${path}" | xargs) || return 1
    read -ra bytes <<< "${header}"
    (( ${#bytes[@]} == 19 )) || return 1
    printf -v expected '%016X%08X%08X' "${seq}" "$((16#${end%/*}))" "$((16#${end#*/}))"
    printf -v actual '%02X' "${bytes[@]:0:16}"
    [[ ${actual} = "${expected}" ]] || return 1
    (( bytes[16] < 2 && bytes[17] == 1 && bytes[18] < 2 )) || return 1
    length=$((27 + 9 * bytes[18]))
    actual=$(stat -c %s "${path}") || return 1
    (( actual >= offset + length )) || return 1
    echo "${length}"
}

fact_recovery() {
    local point=$1 oid xid row segment first_seq first_end path prefix digest original_offset
    local changed_segment seq end hex checkpoint query origins length endpos durable
    parallel_seed
    oid=$(src -c "select 'cr.acct'::regclass::oid")
    xid=$(src -c 'update cr.acct set balance=10 where id=1 returning xmin::text')
    poll 'the keyed update to commit on the target' fact_value 10
    row=$(fact_spool_record "${xid}") || fail 'missing indexed keyed transaction'
    read -r segment first_seq first_end <<< "${row}"
    poll 'the keyed update to reach the saved checkpoint' fact_checkpointed "${first_end}"
    original_offset=$(parallel_db "select record_offset from cdc_target_fact_revision where oid=${oid} and fact='keyed'")
    [[ ${original_offset} =~ ^[0-9]+$ ]] || fail 'missing original keyed fact'
    check 'source facts catalog journal' wal "$(parallel_db 'pragma journal_mode')"
    path=${spool:?}/${segment}.asg
    prefix=$(stat -c %s "${path}")
    digest=$(sha256sum "${path}")
    check 'checkpoint has one 64-bit floor per worker' 16 \
        "$(parallel_db 'select length(required_origins) from sentinel where id=1')"
    checkpoint=$(parallel_db 'select replay_lsn,hex(required_origins) from sentinel where id=1')
    check 'both original worker origins have positions' t \
        "$(tgt -c "select count(*)=2 and count(pg_replication_origin_progress(roname,true))=2
                   from pg_replication_origin where roname in ('${S:?}','${S}_w1')")"
    origins=$(parallel_origins)
    src -c 'alter table cr.acct replica identity full'

    # SQLite adds one to the PRAGMA value in Db.safety_level. Read the actual writer handle.
    local mode='printf "FACTS-SYNC %u\n", ((struct sqlite3 *)options->catalog->db)->aDb[0].safety_level'
    if [[ ${point} = before ]]; then
        parallel_break "$(parallel_process dispatch)" 'dispatch_append if record->barrier' \
            -ex "${mode/options->/state->options->}" -ex kill
    else
        parallel_break "$(parallel_process dispatch)" 'dispatch_sync if !directory' \
            -ex "${mode}" -ex finish -ex kill
    fi
    xid=$(src -c 'update cr.acct set balance=11 where id=1 returning xmin::text')
    if [[ ${point} = before ]]; then parallel_hit dispatch_append; else parallel_hit dispatch_sync; fi
    parallel_crashed
    grep -Eq '^FACTS-SYNC (3|4)$' "${TMPDIR}/gdb.log" || fail 'source facts writer did not use FULL or EXTRA sync'
    row=$(fact_spool_record "${xid}") || fail 'missing indexed identity-change transaction'
    read -r changed_segment seq end <<< "${row}"
    check 'the changed definition belongs to the next assignment in this segment' \
        "${segment} $((first_seq + 1))" "${changed_segment} ${seq}"
    printf -v hex '%08X%08X' "$((16#${end%/*}))" "$((16#${end#*/}))"
    query="select fact||'|'||first_end from cdc_target_fact_revision where oid=${oid} and record_offset>${original_offset}"
    check 'independent reader sees the committed revision before barrier publication' "serial|${hex}" "$(parallel_db "${query}")"
    check 'unpublished barrier kept the saved checkpoint and its worker floors' "${checkpoint}" \
        "$(parallel_db 'select replay_lsn,hex(required_origins) from sentinel where id=1')"
    check 'unpublished barrier left both target origins at their prior positions' "${origins}" "$(parallel_origins)"
    check 'unpublished update has no target effect' 10 "$(tgt -c 'select balance from cr.acct where id=1')"
    if [[ ${point} = before ]]; then
        check 'the assignment file still contains only the checkpointed prefix' "${digest}" "$(sha256sum "${path}")"
    else
        length=$(fact_barrier_size "${path}" "${prefix}" "${seq}" "${end}") || fail 'missing complete identity-change barrier at sync'
        check 'the file sync covers exactly the identity-change barrier' "$((prefix + length))" "$(stat -c %s "${path}")"
        grep -qF "Synced spool file \"${path}\" at $((prefix + length)) bytes" "${TMPDIR}/parallel.log" ||
            fail 'missing successful assignment sync'
        durable=$(sha256sum < "${path}")
    fi

    src -c 'update cr.acct set balance=balance+1 where id=1'
    endpos=$(src -c 'select pg_current_wal_flush_lsn()')
    parallel_resume "${endpos}"
    fact_barrier_size "${path}" "${prefix}" "${seq}" "${end}" > /dev/null || fail 'resume lost the identity-change barrier'
    if [[ ${point} = after ]]; then
        check 'resume kept the complete synced barrier and its assigned worker' "${durable}" \
            "$(head -c "$((prefix + length))" "${path}" | sha256sum)"
    fi
    check 'resume retained the changed revision and its first transaction' "serial|${hex}" "$(parallel_db "${query}")"
    check 'target applied both committed updates' 12 "$(tgt -c 'select balance from cr.acct where id=1')"
}

case_fact_before_assignment() { fact_recovery before; }
case_fact_after_assignment() { fact_recovery after; }
