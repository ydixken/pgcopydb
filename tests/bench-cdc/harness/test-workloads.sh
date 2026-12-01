#!/usr/bin/env bash
# Check workload inputs before the runner creates any disposable resource.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$PATH"
export BENCH_LOCK="$tmp/lock" IMAGE_BASE=base WANT_BASE=base IMAGE_CAND=cand WANT_CAND=cand
cat >"$tmp/podman" <<'MOCK'
#!/usr/bin/env bash
case "$*" in
  'machine inspect') [[ ${MOCK_MACHINE_UNAVAILABLE:-0} == 0 ]] ;;
  'machine ssh '*) echo 107374182400 ;;
  'machine list '*) echo '[]' ;;
  'network create '*) exit 1 ;;
esac
MOCK
chmod +x "$tmp/podman"

for workload in H U T; do
  if LABEL=$workload "$here/run-rel.sh" "$tmp/out" PERF-8 "$workload" >"$tmp/$workload.log" 2>&1; then
    echo "$workload was expected to stop before creating a network" >&2
    exit 1
  fi
  grep -Fxq 'full_size=1' "$tmp/out/$workload/run.env"
  test ! -e "$BENCH_LOCK"
done
for variant in PERF-1 PERF-8; do
  if LABEL=gate-$variant DST_CPUS=8 "$here/run-rel.sh" "$tmp/out" "$variant" A phase2 >"$tmp/$variant.log" 2>&1; then
    echo "$variant was expected to stop before creating a network" >&2
    exit 1
  fi
  grep -Fxq 'full_size=1' "$tmp/out/gate-$variant/run.env"
  grep -Fxq 'bench_profile=phase2' "$tmp/out/gate-$variant/run.env"
done
grep -Fxq 'trace_overlap=0' "$tmp/out/gate-PERF-1/run.env"
grep -Fxq 'trace_overlap=1' "$tmp/out/gate-PERF-8/run.env"
if LABEL=wrong-quota DST_CPUS=4 "$here/run-rel.sh" "$tmp/out" PERF-8 A phase2 >"$tmp/wrong-quota.log" 2>&1; then
  echo 'phase 2 accepted a noncanonical target quota' >&2
  exit 1
fi
test ! -e "$tmp/out/wrong-quota/run.env"
if [[ $OSTYPE == darwin* ]]; then
  if LABEL=unknown-machine MOCK_MACHINE_UNAVAILABLE=1 "$here/run-rel.sh" "$tmp/out" PERF-8 A phase2 \
      >"$tmp/unknown-machine.log" 2>&1; then
    echo 'phase 2 accepted unavailable host contention checks' >&2
    exit 1
  fi
  grep -Fq 'requires Podman machine inspection' "$tmp/unknown-machine.log"
  test ! -e "$tmp/out/unknown-machine/run.env"
fi
if LABEL=trace-diagnostic TRACE_OVERLAP=1 "$here/run-rel.sh" "$tmp/out" PERF-8 A >"$tmp/trace-diagnostic.log" 2>&1; then
  echo 'the diagnostic was expected to stop before creating a network' >&2
  exit 1
fi
grep -Fxq 'full_size=0' "$tmp/out/trace-diagnostic/run.env"
grep -Fxq 'txns=300000' "$tmp/out/H/run.env"
grep -Fxq 'seed=4244' "$tmp/out/H/run.env"
grep -Fxq -- '-b tpcb-like' "$tmp/out/H/gen/pgbench.args"
grep -Fxq 'create unique index h1_id_k_uq on public.h1 (id, k);' "$tmp/out/U/gen/schema.sql"
grep -Fxq -- '-f scripts/t_barrier.sql@2000' "$tmp/out/T/gen/pgbench.args"
awk -F@ '{ n += $NF } END { if (n != 100000) exit 1 }' "$tmp/out/T/gen/pgbench.args"
grep -Fxq 'alter table public.t_barrier enable always trigger bench_always;' "$tmp/out/T/gen/schema.sql"
if LABEL=T-no-trigger T_DROP_TRIGGER=1 "$here/run-rel.sh" "$tmp/out" PERF-8 T >"$tmp/T-no-trigger.log" 2>&1; then
  echo "the T control was expected to stop before creating a network" >&2
  exit 1
fi
grep -Fxq 'full_size=0' "$tmp/out/T-no-trigger/run.env"
cmp "$tmp/out/T/gen/schema.sql" "$tmp/out/T-no-trigger/gen/schema.sql"
cmp "$tmp/out/T/gen/pgbench.args" "$tmp/out/T-no-trigger/gen/pgbench.args"
if LABEL=T-serial T_DROP_TRIGGER=1 "$here/run-rel.sh" "$tmp/out" PERF-1 T >"$tmp/T-serial.log" 2>&1; then
  echo 'the serial control was expected to stop before creating a network' >&2
  exit 1
fi
grep -Fxq 'drop trigger bench_always on public.t_barrier;' "$tmp/out/T-serial/gen/schema.sql"
echo 'PASS: H/U/T inputs, identical parallel T setup, exact barrier workload weight and separate control'

export W="$tmp/control" N=2 WW=1 PGCOPYDB_FOLLOW_MODE=performance
export PGCOPYDB_SOURCE_PGURI=source PGCOPYDB_TARGET_PGURI=target
mkdir -p "$W/rel/schema" "$W/rel/cdc"
catalog=$W/rel/schema/source.db
sqlite3 "$catalog" "create table sentinel(id, startpos, apply, replay_lsn);
  insert into sentinel values (1, '0/100', 0, '0/0');
  create table cdc_target_facts(oid); create table cdc_target_fact_revision(oid);"
cat >"$tmp/psql" <<'MOCK'
#!/usr/bin/env bash
set -eu
case $5 in
  'select confirmed_flush_lsn from pg_replication_slots'*) echo "${SLOT_CONFIRM:-0/100}" ;;
  'select count(*) from pg_replication_origin'*) echo "${ORIGINS_AT_START:-2}" ;;
  'drop trigger bench_always on public.t_barrier') echo "$3" >>"$W/ddl" ;;
  *) exit 1 ;;
esac
MOCK
chmod +x "$tmp/psql"
reject_control() {
  if "$here/inner-rel.sh" drop-t-trigger >"$tmp/control.log" 2>&1; then
    echo "accepted an ineligible T control" >&2
    exit 1
  fi
  grep -Fq "$1" "$tmp/control.log"
  test ! -e "$W/ddl"
}
SLOT_CONFIRM=0/140 reject_control 'inactive slot and all origins at creation'
ORIGINS_AT_START=1 reject_control 'inactive slot and all origins at creation'
printf x >"$W/rel/cdc/0000000000000001.asg"
reject_control 'without assignments'
rm "$W/rel/cdc/0000000000000001.asg"
sqlite3 "$catalog" 'insert into cdc_target_facts values (1)'
reject_control 'no target facts'
sqlite3 "$catalog" 'delete from cdc_target_facts; insert into cdc_target_fact_revision values (1)'
reject_control 'no target facts'
sqlite3 "$catalog" 'delete from cdc_target_fact_revision'
"$here/inner-rel.sh" drop-t-trigger >"$tmp/control.log"
diff -u <(printf '%s\n' source target) "$W/ddl"
echo 'PASS: T-off changes both fixture schemas only at a clean parallel bootstrap'
