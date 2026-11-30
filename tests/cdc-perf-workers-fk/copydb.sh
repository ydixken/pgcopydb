#! /bin/bash

set -euo pipefail

# Post-data must restore the target foreign keys before any CDC is applied.
# Both source TRUNCATE forms must preserve that schema and converge.

SRC=${PGCOPYDB_SOURCE_PGURI}
TGT=${PGCOPYDB_TARGET_PGURI}

sql() { psql -X -q -At -v ON_ERROR_STOP=1 -d "$@"; }
check() { echo "${1}: want [${2}] got [${3}]"; test "${2}" = "${3}"; }

# pgrep exits 1 when nothing matches, and 2 or more when it failed to look
no_pgcopydb() {
    local rc=0
    pgrep -a -x pgcopydb || rc=$?
    if [ "${rc}" -ne 1 ]; then
        echo "FAIL: pgcopydb processes are left after $1, pgrep exit ${rc}" >&2
        exit 1
    fi
}

# settled what: no pgcopydb process is left within 15 s
settled() {
    for _ in $(seq 30); do
        pgrep -x pgcopydb > /dev/null || break
        sleep 0.5
    done
    no_pgcopydb "$1"
}

# fail message: stop the run and show its log
fail() {
    kill "${pid}" 2> /dev/null || true
    pkill -f '^pgcopydb: ' 2> /dev/null || true
    cat "${log}"
    echo "FAIL ${label}: $1" >&2
    exit 1
}

flush_lsn() { sql "${SRC}" -c 'select pg_current_wal_flush_lsn()'; }

FKEYS="from pg_constraint c where contype = 'f' and connamespace = 'fk'::regnamespace"

# fkeys uri: name, validity, enforcement and definition of each foreign key
fkeys() {
    sql "$1" -c "select string_agg(format('%s %s %s %s %s', conrelid::regclass, conname, convalidated, ${ENFORCED}, pg_get_constraintdef(oid)), E'\n' order by conrelid::regclass::text, conname) ${FKEYS}"
}

comment() { sql "$1" -c "select obj_description(oid, 'pg_constraint') ${FKEYS} and conname = 'child_parent_fk'"; }

digest() {
    local t out=''
    for t in fk.parent fk.child fk.ref fk.nv fk.ne fk.pc fk.k; do
        out="${out} ${t}=$(sql "$1" -c "select count(*) || ':' || md5(coalesce(string_agg(x::text, ',' order by x::text), '')) from ${t} x")"
    done
    echo "${out# }"
}

# applied what: the target holds the rows of the source within 60 s
applied() {
    for _ in $(seq 120); do
        [ "$(digest "${TGT}")" = "$(digest "${SRC}")" ] && return
        kill -0 "${pid}" 2> /dev/null || break
        sleep 0.5
    done
    fail "the target does not hold the rows of the source $1"
}

# finish secs: rc is the exit status of the run, 124 while it still runs
finish() {
    rc=124
    for _ in $(seq $(($1 * 2))); do
        if ! kill -0 "${pid}" 2> /dev/null; then
            rc=0
            wait "${pid}" || rc=$?
            return
        fi
        sleep 0.5
    done
}

# cleanup: drop the slots, publications and origins of the last run, whose
# post-data restored no publication on the target
cleanup() {
    settled "${label}"
    pgcopydb stream cleanup --dir "${dir}" > "${dir}-cleanup.log" 2>&1 ||
        { cat "${dir}-cleanup.log"; echo "FAIL ${label}: cleanup" >&2; exit 1; }
    check "${label} objects left after cleanup" '0 0 0 0' \
          "$(sql "${SRC}" -c 'select count(*) from pg_replication_slots') $(sql "${SRC}" -c 'select count(*) from pg_publication') $(sql "${TGT}" -c 'select count(*) from pg_replication_origin') $(sql "${TGT}" -c 'select count(*) from pg_publication')"
}

pgcopydb ping

# conenforced is new in Postgres 18
version=$(sql "${SRC}" -c 'show server_version_num')
if [ "${version}" -ge 180000 ]; then
    ENFORCED=conenforced
else
    ENFORCED="'-'"
fi

# fk.pc references fk.ref, so TRUNCATE fk.parent, fk.child runs on the source
sql "${SRC}" <<'SQL'
create schema fk;
create table fk.parent(id bigint primary key, v text);
create table fk.child(id bigint primary key, pid bigint, v text);
alter table fk.child add constraint child_parent_fk
      foreign key (pid) references fk.parent(id);
comment on constraint child_parent_fk on fk.child is 'a child needs a parent';
create table fk.ref(id bigint primary key);
create table fk.nv(id bigint primary key, rid bigint);
create table fk.ne(id bigint primary key, rid bigint);
create table fk.pc(id bigint, rid bigint references fk.ref(id)) partition by range (id);
create table fk.pc1 partition of fk.pc for values from (0) to (1000000);
create table fk.k(id bigint, v text);
insert into fk.parent select i, 'seed' from generate_series(1, 10) i;
insert into fk.child select i, i, 'seed' from generate_series(1, 10) i;
insert into fk.ref select i from generate_series(1, 10) i;
insert into fk.pc select i, i from generate_series(1, 10) i;
insert into fk.nv values (1, 1), (2, 999);
alter table fk.nv add constraint nv_ref_fk
      foreign key (rid) references fk.ref(id) not valid;
insert into fk.ne values (1, 999);
SQL

want=4
if [ "${ENFORCED}" = conenforced ]; then
    sql "${SRC}" -c 'alter table fk.ne add constraint ne_ref_fk foreign key (rid) references fk.ref(id) not enforced'
    want=5
fi

# fk.pc1 has its own copy of the foreign key of fk.pc
check 'foreign keys on the source' "${want}" "$(sql "${SRC}" -c "select count(*) ${FKEYS}")"
check 'NOT VALID foreign key with a violating row on the source' 'f 1' \
      "$(sql "${SRC}" -c "select convalidated ${FKEYS} and conname = 'nv_ref_fk'") $(sql "${SRC}" -c 'select count(*) from fk.nv where rid not in (select id from fk.ref)')"
if [ "${ENFORCED}" = conenforced ]; then
    check 'NOT ENFORCED foreign key on the source' f \
          "$(sql "${SRC}" -c "select conenforced ${FKEYS} and conname = 'ne_ref_fk'")"
fi
check 'comment on child_parent_fk on the source' 'a child needs a parent' "$(comment "${SRC}")"

label=foreign-keys
dir=/tmp/${label}
log=${dir}.log
pgcopydb clone --follow --verbose --dir "${dir}" --wal-workers 3 > "${log}" 2>&1 &
pid=$!
for _ in $(seq 240); do
    grep -q 'Started single-slot dispatch process' "${log}" && break
    kill -0 "${pid}" 2> /dev/null || break
    sleep 0.5
done
grep -q 'Started single-slot dispatch process' "${log}" || fail 'dispatcher did not start'
check 'source slot and publication' 'pgcopydb pgcopydb' \
      "$(sql "${SRC}" -c 'select slot_name from pg_replication_slots') $(sql "${SRC}" -c 'select pubname from pg_publication')"
check 'target origins' 'pgcopydb pgcopydb_w1 pgcopydb_w2' \
      "$(sql "${TGT}" -c 'select string_agg(roname, chr(32) order by roname collate "C") from pg_replication_origin')"
check 'target foreign keys while following' "$(fkeys "${SRC}")" "$(fkeys "${TGT}")"
check 'target foreign key comment while following' "$(comment "${SRC}")" "$(comment "${TGT}")"

sql "${SRC}" -c 'truncate fk.parent, fk.child' \
             -c "insert into fk.parent select i, 'listed' from generate_series(1, 20) i" \
             -c "insert into fk.child select i, i, 'listed' from generate_series(1, 20) i"
applied 'after TRUNCATE of both tables'
sql "${SRC}" -c 'truncate fk.parent cascade' \
             -c "insert into fk.parent select i, 'cascade' from generate_series(1, 15) i" \
             -c "insert into fk.child select i, i, 'cascade' from generate_series(1, 15) i" \
             -c "insert into fk.k values (1, 'cascade'), (1, 'cascade')"
pgcopydb stream sentinel set endpos --dir "${dir}" "$(flush_lsn)" > /dev/null
finish 120
[ "${rc}" -eq 0 ] || fail "clone --follow exit ${rc}"
grep -qF 'Follow mode is now done, 3 WAL workers reached endpos' "${log}" || fail 'not every worker finished'
check 'final table contents' "$(digest "${SRC}")" "$(digest "${TGT}")"
check 'final foreign keys' "$(fkeys "${SRC}")" "$(fkeys "${TGT}")"
check 'final foreign key comment' "$(comment "${SRC}")" "$(comment "${TGT}")"
check 'deferred foreign key files' 'none' "$(ls "${dir}"/schema/fkeys* 2> /dev/null || echo none)"
cleanup
echo 'PASS: three workers apply both TRUNCATE forms with foreign keys in place'
