#!/usr/bin/env bash
# One run of one variant on one workload, on fresh bench-rel-* containers under
# the shared podman lock: base clone, init, backlog, then the receive phase with
# apply off and the apply phase. Results go to OUTDIR/<label>/ (result.json).
# Usage: run-rel.sh OUTDIR VARIANT WORKLOAD [phase2]
# (environment: BENCH_LOCK, IMAGE_BASE, WANT_BASE, IMAGE_CAND, WANT_CAND for the
# local-build variants, IMAGE_V27 and WANT_V27 for the V27 variants)
set -euo pipefail

out=${1:?usage: run-rel.sh OUTDIR VARIANT WORKLOAD}
variant=${2:?variant}
workload=${3:?workload}
bench_profile=${4:-}
here=$(cd "$(dirname "$0")" && pwd)
s0=${STAGE0:-$here/../workload-a}
# no default: a default lock would let two users of the podman machine run at once
lock=${BENCH_LOCK:?run-rel.sh: set BENCH_LOCK to the shared podman lock directory}
d_v26=ghcr.io/ydixken/pgcopydb-operator/runner:v0.26.0 d_v27=ghcr.io/ydixken/pgcopydb-operator/runner:v0.27.0
d_pg=docker.io/library/postgres:18.7 d_s0=$here/../workload-a d_big_in=100000
image_v26=${IMAGE_V26:-$d_v26}
image_v27=${IMAGE_V27:-$d_v27}
pg_image=${PG_IMAGE:-$d_pg}
clients=${CLIENTS:-16}
timeout_s=${PHASE_TIMEOUT:-3600}
# the host has 18 cores and the VM 14: past 4 cores of other host work the
# VM's vCPUs wait for a core
host_cpu_limit=${HOST_CPU_LIMIT:-400}
if ! podman machine inspect >/dev/null 2>&1; then
  if [[ $bench_profile == phase2 && $OSTYPE == darwin* ]]; then
    echo "run-rel.sh: phase2 requires Podman machine inspection for host contention checks" >&2
    exit 2
  fi
  host_cpu_limit=off
fi
export SRC_CPUS=${SRC_CPUS:-4} DST_CPUS=${DST_CPUS:-2} POD_CPUS=${POD_CPUS:-8}
big_in=${BIG_IN:-$d_big_in}
t_drop_trigger=${T_DROP_TRIGGER:-0}
case "$workload:$t_drop_trigger" in
  *:0 | T:1) ;;
  *) echo "run-rel.sh: T_DROP_TRIGGER must be 0, or 1 for workload T" >&2; exit 2 ;;
esac
receive_boundary=${RECEIVE_BOUNDARY:-0}
[[ $receive_boundary == 0 || $receive_boundary == 1 ]] ||
  { echo "run-rel.sh: RECEIVE_BOUNDARY must be 0 or 1" >&2; exit 2; }
trace_overlap=${TRACE_OVERLAP:-0}
[[ $trace_overlap == 0 || $trace_overlap == 1 ]] ||
  { echo "run-rel.sh: TRACE_OVERLAP must be 0 or 1" >&2; exit 2; }
case $bench_profile in
  '') ;;
  phase2)
    [[ $variant =~ ^PERF-(1|2|4|8|16)$ && -z ${TRACE_OVERLAP+x} && ${HOST_CPU_LIMIT:-400} == 400 ]] ||
      { echo "run-rel.sh: phase2 requires a PERF variant and uses the default trace and host contention checks" >&2; exit 2; }
    [[ $variant == PERF-1 ]] || trace_overlap=1 ;;
  *) echo "run-rel.sh: unknown benchmark profile $bench_profile" >&2; exit 2 ;;
esac
live_rate=${LIVE_RATE:-0}
live_seconds=${LIVE_SECONDS:-30}
live_reference=${LIVE_REFERENCE_TPS:-0}
[[ $live_rate =~ ^(0|[1-9][0-9]*)$ ]] ||
  { echo "run-rel.sh: LIVE_RATE must be a nonnegative integer" >&2; exit 2; }
# the matrix keeps only runs at the default size, seed, quotas, images and workload source
full_size=1
# IMAGE_V27 is an input of the V27 variants, not an override, so it is left out here
[[ -z ${TXNS:-}${SEED:-}${CLIENTS:-}${PRE_COMPARE_SQL:-} && "$SRC_CPUS $POD_CPUS $big_in" == "4 8 $d_big_in" &&
  $receive_boundary == 0 && $t_drop_trigger == 0 && $live_rate == 0 &&
  ( $trace_overlap == 0 || $bench_profile == phase2 ) &&
  ( $DST_CPUS == 2 || $DST_CPUS == 8 ) &&
  $image_v26 == "$d_v26" && $pg_image == "$d_pg" &&
  $(cd "$s0" 2>/dev/null && pwd -P) == "$(cd "$d_s0" 2>/dev/null && pwd -P)" ]] || full_size=0
if [[ $bench_profile == phase2 && $full_size == 0 ]]; then
  echo "run-rel.sh: phase2 requires the full-size workload and canonical quotas" >&2
  exit 2
fi

case $workload in
  # need_gib: the free space a full-size run needs, measured on the smoke runs
  A | U | T) txns=${TXNS:-1280000} seed=${SEED:-4242} need_gib=${NEED_GIB:-12}
     ht_list=public.h1,public.h2,public.h3,public.h4,public.w01 ;;
  B) txns=${TXNS:-88000} seed=${SEED:-4243} need_gib=${NEED_GIB:-16}
     ht_list=public.b1,public.b2 ;;
  H) txns=${TXNS:-300000} seed=${SEED:-4244} need_gib=${NEED_GIB:-12}
     ht_list=public.pgbench_branches ;;
  *) echo "run-rel.sh: workload must be A, B, H, U or T" >&2; exit 2 ;;
esac
# mode goes into the runner container's environment; rl replaces follow with a plain drain
mode='' rl=0
case $variant in
  V26-1) image=$image_v26 want=0.18.144.g86bf908 n=1 ww=0 ht='' ;;
  V27-1 | V27-8 | V27-8HT)
    # the V27 variants measure the sqlite mode of a build of this repository, not a
    # published runner, so both settings are required inputs
    for v in IMAGE_V27 WANT_V27; do
      [[ -n ${!v:-} ]] || { echo "run-rel.sh: $variant needs IMAGE_V27 and WANT_V27; $v is unset" >&2; exit 2; }
    done
    image=$IMAGE_V27 want=$WANT_V27 ww=1 ht=''
    case $variant in V27-1) n=1 ;; V27-8) n=8 ;; V27-8HT) n=8 ht=$ht_list ;; esac ;;
  BASE-1 | CAND-1 | PERF-1 | PERF-2 | PERF-4 | PERF-8 | PERF-16 | RL)
    # these images are local builds, so all four settings are required inputs
    for v in IMAGE_BASE WANT_BASE IMAGE_CAND WANT_CAND; do
      [[ -n ${!v:-} ]] || { echo "run-rel.sh: $variant needs IMAGE_BASE, WANT_BASE, IMAGE_CAND and WANT_CAND; $v is unset" >&2; exit 2; }
    done
    if [[ $variant == BASE-1 ]]; then image=$IMAGE_BASE want=$WANT_BASE; else image=$IMAGE_CAND want=$WANT_CAND; fi
    n=1 ww=1 ht=''
    # the candidate runs sqlite mode by default, so performance mode is set explicitly
    case $variant in
      PERF-*) mode=performance; n=${variant#PERF-} ;;
      RL) rl=1 ;;
    esac ;;
  *) echo "run-rel.sh: unknown variant $variant" >&2; exit 2 ;;
esac
parallel_t_control=0
if ((t_drop_trigger && n > 1)) && [[ $mode == performance ]]; then parallel_t_control=1; fi
((txns % clients == 0)) || { echo "run-rel.sh: TXNS must be a multiple of CLIENTS" >&2; exit 2; }
if ((receive_boundary)) && [[ $workload != A || $mode != performance || $n -le 1 || -z ${TXNS:-} ]]; then
  echo "run-rel.sh: RECEIVE_BOUNDARY=1 requires workload A, multiple performance workers and an explicit smoke TXNS" >&2
  exit 2
fi
if ((trace_overlap)) && [[ $mode != performance || $n -le 1 ]]; then
  echo "run-rel.sh: TRACE_OVERLAP=1 requires multiple performance workers" >&2
  exit 2
fi
if ((trace_overlap)) && ! command -v python3 >/dev/null; then
  echo "run-rel.sh: TRACE_OVERLAP=1 requires Python 3" >&2
  exit 2
fi
if ((live_rate)) && { [[ $workload != A || ! $variant =~ ^PERF-(1|8)$ ||
  ! $live_seconds =~ ^[1-9][0-9]*$ || ! $live_reference =~ ^[1-9][0-9]*$ ||
  -n ${TXNS:-}${PRE_COMPARE_SQL:-} ]] ||
  ((live_seconds < 15 || live_rate == live_reference || receive_boundary || trace_overlap)); }; then
  echo "run-rel.sh: live lag needs A, PERF-1 or PERF-8, at least 15 seconds and a distinct positive reference TPS" >&2
  exit 2
fi
label=${LABEL:-$workload-$variant-$(date +%Y%m%dT%H%M%S)}

rd=$out/$label
[[ -e $rd ]] && { echo "run-rel.sh: $rd exists" >&2; exit 2; }
mkdir -p "$rd"
rd=$(cd "$rd" && pwd)
W=/var/run/pgcopydb
log() { echo "$(date +%T) $*" | tee -a "$rd/run.log"; }
env_() { echo "$1=$2" >>"$rd/run.env"; }

objects() {
  { podman ps -a --format '{{.Names}}' && podman pod ls --format '{{.Name}}' &&
    podman volume ls --format '{{.Name}}' && podman network ls --format '{{.Name}}'; } | awk '/^bench-rel-/'
}
teardown() {
  local id volume pod_state
  for id in "$load_id" "$runner_id" "$dst_id" "$src_id"; do
    [[ -z $id ]] || podman rm -f -t 5 "$id" >/dev/null 2>&1 || true
  done
  if [[ -n $pod_id ]] && pod_state=$(podman pod inspect "$pod_id") &&
     jq -e --arg id "$pod_id" 'if type == "array" and length == 1 then .[0] else . end
       | (.InfraContainerID // "") as $infra
       | (.Id // .ID) == $id and (.Containers | type == "array")
       and all(.Containers[]; (.Id // .ID // "") == $infra and $infra != "")' \
       <<<"$pod_state" >/dev/null; then
    podman pod rm -f -t 5 "$pod_id" >/dev/null 2>&1 || true
  fi
  for volume in "$src_volume" "$dst_volume" "$work_volume"; do
    if [[ -n $volume && $(podman volume inspect --format "$owner_format" "$volume") == "$me" ]]; then
      podman volume rm "$volume" >/dev/null 2>&1 || true
    fi
  done
  if [[ -n $network && $(podman network inspect --format "$owner_format" "$network") == "$me" ]]; then
    podman network rm "${network_id:-$network}" >/dev/null 2>&1 || true
  fi
}
# any other running container shares the CPUs and the disk
others() { podman ps --format '{{.Names}}' | grep -v '^bench-rel-' | sed "s/^/$(date +%s) /" || true; }

me="bench-rel $label $$ $(date +%s)"
owner_label="pgcopydb.bench.owner=$me"
owner_format='{{ index .Labels "pgcopydb.bench.owner" }}'
network='' network_id='' src_volume='' dst_volume='' work_volume=''
pod_id='' src_id='' dst_id='' runner_id='' load_id=''
locked=0 sampler='' load_pid='' active_command=''
finish() {
  local rc=$? child
  [[ -n $sampler ]] && { kill "$sampler"; wait "$sampler"; } 2>/dev/null || true
  for child in "$active_command" "$load_pid"; do
    if [[ -n $child ]] && jobs -pr | grep -Fxq "$child"; then
      kill "$child" 2>/dev/null || true
      wait "$child" 2>/dev/null || true
    fi
  done
  if ((locked)); then
    if [[ $(cat "$lock/owner" 2>/dev/null) != "$me" ]]; then
      log "lock owner changed, skipped object cleanup"
      exit 4
    fi
    [[ -z $runner_id ]] || podman cp "$runner_id:$W/logs" "$rd/" >/dev/null 2>&1 || true
    others >>"$rd/others.log"
    seen=$(awk '{ print $2 }' "$rd/others.log" | sort -u | paste -sd, -)
    env_ others "$seen"
    env_ contended "$([[ -n $seen ]] && echo 1 || echo 0)"
    [[ -z $seen ]] || log "other containers ran during this run: $seen; run contended"
    vms=$(awk '{ print $2 }' "$rd/machines.log" 2>/dev/null | sort -u | paste -sd, -)
    env_ machines "$vms"
    [[ -z $vms ]] || log "other podman machines ran during this run: $vms; run contended"
    teardown
    if remaining=$(objects); then
      env_ leftover_objects "$(grep -c . <<<"$remaining" || true)"
      [[ -z $remaining ]] || { log "left behind: $(paste -sd, - <<<"$remaining")"; ((rc)) || rc=4; }
    else
      log "could not inventory remaining benchmark objects"
      ((rc)) || rc=4
    fi
    if [[ $(cat "$lock/owner" 2>/dev/null) == "$me" ]]; then
      rm -f "$lock/owner"
      rmdir "$lock" || { log "lock directory was not empty"; ((rc)) || rc=4; }
    else
      log "lock owner changed, left in place"
    fi
    env_ rc "$rc"
    "$here/result-rel.sh" "$rd" >"$rd/result.json" 2>>"$rd/run.log" || log "result-rel.sh failed"
    log "exit $rc, valid=$(jq -r .valid "$rd/result.json" 2>/dev/null)"
  fi
  exit "$rc"
}
trap finish EXIT
trap 'exit 130' INT TERM

warned=0
until mkdir "$lock" 2>/dev/null; do
  # the runbook: report a lock older than 3 hours, never break it
  if ((!warned)) && (($(date +%s) - $(stat -f %m "$lock" 2>/dev/null || date +%s) > 10800)); then
    echo "run-rel.sh: $lock is older than 3 hours (owner: $(cat "$lock/owner" 2>/dev/null)); report it, still waiting" >&2
    warned=1
  fi
  sleep 20
done
echo "$me" >"$lock/owner"
locked=1
: >"$rd/others.log"
: >"$rd/machines.log"
{
  echo "label=$label"; echo "variant=$variant"; echo "workload=$workload"; echo "n=$n"; echo "wal_workers_flag=$ww"
  echo "high_traffic=$ht"; echo "txns=$txns"; echo "full_size=$full_size"; echo "clients=$clients"; echo "seed=$seed"; echo "image=$image"
  echo "t_drop_trigger=$t_drop_trigger"
  # a flag, not the text: the SQL may hold '=' or a newline, which run.env cannot carry
  echo "follow_mode=$mode"; echo "pre_compare_sql=$([[ -n ${PRE_COMPARE_SQL:-} ]] && echo 1 || echo 0)"
  echo "receive_boundary=$receive_boundary"
  echo "trace_overlap=$trace_overlap"
  [[ -z $bench_profile ]] || echo "bench_profile=$bench_profile"
  echo "live_rate=$live_rate"
  echo "live_seconds=$live_seconds"
  echo "live_reference_tps=$live_reference"
  echo 'expect_phase2_stats=1'
  echo "image_id=$(podman image inspect -f '{{.Id}}' "$image" 2>/dev/null)"; echo "pg_image=$pg_image"
  echo "cpus=src:$SRC_CPUS,dst:$DST_CPUS,pod:$POD_CPUS"; echo "started=$(date +%s)"
  echo "host_cpu_limit=$host_cpu_limit"
  echo "src_cpus=$SRC_CPUS"; echo "dst_cpus=$DST_CPUS"; echo "pod_cpus=$POD_CPUS"
  echo "image_v26=$image_v26"; echo "image_v27=$image_v27"; echo "stage0=$s0"; echo "big_in=$big_in"
  echo "image_base=${IMAGE_BASE:-}"; echo "image_cand=${IMAGE_CAND:-}"
  echo "image_base_id=$([[ -n ${IMAGE_BASE:-} ]] && podman image inspect -f '{{.Id}}' "$IMAGE_BASE" 2>/dev/null)"
  echo "image_cand_id=$([[ -n ${IMAGE_CAND:-} ]] && podman image inspect -f '{{.Id}}' "$IMAGE_CAND" 2>/dev/null)"
} >"$rd/run.env"
existing=$(objects) || { log "could not inventory benchmark objects"; exit 1; }
[[ -z $existing ]] || { log "bench-rel objects exist before the run: $(paste -sd, - <<<"$existing")"; exit 1; }
free=$("$here/sample-rel.sh" --free)
env_ free_gib_before $((free >> 30))
((free >= need_gib << 30)) || { log "only $((free >> 30)) GiB free in the podman machine, need $need_gib"; exit 1; }
others >>"$rd/others.log"
[[ ! -s $rd/others.log ]] || { log "other containers are running, refused to start"; exit 1; }
vms=$("$here/sample-rel.sh" --machines)
[[ -z $vms ]] || { awk -v t="$(date +%s)" '{ print t, $0 }' <<<"$vms" >>"$rd/machines.log"; log "other podman machines run: $(paste -sd, - <<<"$vms")"; exit 1; }

log "run $label: $variant on workload $workload, txns=$txns image=$image"
mkdir -p "$rd/gen"
case $workload in
  A | U)
    "$s0/gen.sh" "$rd/gen" 1 >"$rd/gen.log"
    schema=$s0/schema.sql
    if [[ $workload == U ]]; then
      cat "$schema" "$here/schema-u.sql" >"$rd/gen/schema.sql"
      schema=$rd/gen/schema.sql
    fi ;;
  B)
    "$here/gen-b.sh" "$rd/gen" >"$rd/gen.log"
    schema=$here/schema-b.sql ;;
  H)
    printf '%s\n' '-b tpcb-like' >"$rd/gen/pgbench.args" ;;
  T)
    [[ $big_in == 100000 ]] || { log "workload T requires BIG_IN=100000"; exit 2; }
    BIG_IN=98000 "$s0/gen.sh" "$rd/gen" 1 >"$rd/gen.log"
    printf '%s\n' 'insert into public.t_barrier default values;' >"$rd/gen/scripts/t_barrier.sql"
    printf '%s\n' '-f scripts/t_barrier.sql@2000' >>"$rd/gen/pgbench.args"
    schema=$rd/gen/schema.sql
    cat "$s0/schema.sql" "$here/schema-t.sql" >"$schema"
    if ((t_drop_trigger && !parallel_t_control)); then
      printf '%s\n' 'drop trigger bench_always on public.t_barrier;' >>"$schema"
    fi ;;
esac
cp "$here/inner-rel.sh" "$rd/gen/"

network=$(podman network create --label "$owner_label" bench-rel-net)
network_id=$(podman network inspect "$network" | jq -er '.[0].id')
env_ owned_network "$network_id"
src_volume=$(podman volume create --label "$owner_label" bench-rel-src-data)
env_ owned_src_volume "$src_volume"
dst_volume=$(podman volume create --label "$owner_label" bench-rel-dst-data)
env_ owned_dst_volume "$dst_volume"
work_volume=$(podman volume create --label "$owner_label" bench-rel-work)
env_ owned_work_volume "$work_volume"
pg=(-e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=bench --shm-size 1g
  --memory 6g --memory-swap 6g --network bench-rel-net)
# bench-ww's server settings; autovacuum off keeps its timing out of the CPU windows,
# and the checkpoint limits keep checkpoints, so the share of full-page writes, out of the backlog
conf=(-c shared_buffers=1GB -c fsync=on -c synchronous_commit=on -c max_connections=300 -c max_wal_size=16GB
  -c checkpoint_timeout=1h -c autovacuum=off)
src_id=$(podman create --name bench-rel-src "${pg[@]}" --cpus "$SRC_CPUS" -v bench-rel-src-data:/var/lib/postgresql "$pg_image" \
  "${conf[@]}" -c wal_level=logical -c max_replication_slots=48 -c max_wal_senders=48)
env_ owned_src "$src_id"
podman start "$src_id" >/dev/null
dst_id=$(podman create --name bench-rel-dst "${pg[@]}" --cpus "$DST_CPUS" -v bench-rel-dst-data:/var/lib/postgresql "$pg_image" \
  "${conf[@]}" -c max_active_replication_origins=48)
env_ owned_dst "$dst_id"
podman start "$dst_id" >/dev/null
pod_id=$(podman pod create --label "$owner_label" --name bench-rel-pod --infra-name bench-rel-infra --network bench-rel-net \
  --cpus "$POD_CPUS" --memory 8g --memory-swap 8g)
env_ owned_pod "$pod_id"
uris=(-e PGCOPYDB_SOURCE_PGURI=postgres://postgres@bench-rel-src:5432/bench
  -e PGCOPYDB_TARGET_PGURI=postgres://postgres@bench-rel-dst:5432/bench)
runner_env=("${uris[@]}")
# in the container, so that every exec of this run sees the same mode
[[ -n $mode ]] && runner_env+=(-e "PGCOPYDB_FOLLOW_MODE=$mode")
runner_id=$(podman create --name bench-rel-runner --pod "$pod_id" -v bench-rel-work:$W "${runner_env[@]}" \
  "$image" sleep infinity)
env_ owned_runner "$runner_id"
podman start "$runner_id" >/dev/null
load_id=$(podman create --name bench-rel-load --pod "$pod_id" -v bench-rel-work:$W:ro "${uris[@]}" \
  "$pg_image" sleep infinity)
env_ owned_load "$load_id"
podman start "$load_id" >/dev/null
# the work volume goes to the image's own user, after the load container's
# mount of the still empty volume reset its owner
owner=$(podman exec bench-rel-runner sh -c 'echo "$(id -u):$(id -g)"')
podman exec -u root bench-rel-runner chown "$owner" $W
env_ runner_user "$owner"
got=$(podman exec bench-rel-runner pgcopydb --version 2>/dev/null | sed -n 's/^pgcopydb version //p' | head -1)
env_ pgcopydb "$got"
[[ $got == "$want" ]] || { log "image $image runs pgcopydb $got, expected $want"; exit 1; }

run_interruptibly() {
  if [[ -z $sampler ]]; then
    "$@"
    return
  fi
  # Bash handles the sampler's TERM while waiting on a background client.
  local rc=0
  "$@" &
  active_command=$!
  wait "$active_command" || rc=$?
  active_command=''
  return "$rc"
}
rx() { run_interruptibly podman exec -e "N=$n" -e "WW=$ww" -e "HT=$ht" -e "RL=$rl" bench-rel-runner "$@"; }
srcq() { run_interruptibly podman exec bench-rel-src psql -U postgres -d bench -XAtq -c "$1"; }
dstq() { run_interruptibly podman exec bench-rel-dst psql -U postgres -d bench -XAtq -c "$1"; }
check_receive_boundary() {
  local stage=$1 state feedback origins assignments target_row
  state=$(rx pgcopydb stream sentinel get --dir "$W/rel" --json) || return
  feedback=$(srcq "select count(*) = 1 and bool_and(slot_name = 'bench' and confirmed_flush_lsn = '$start_lsn'::pg_lsn)
                     from pg_replication_slots") || return
  origins=$(dstq "select count(*) = $n and
                    bool_and((roname = 'bench' or roname like 'bench\_w%')
                      and pg_replication_origin_progress(roname, false) = '$start_lsn'::pg_lsn)
                    from pg_replication_origin") || return
  assignments=$(rx find "$W/rel/cdc" -maxdepth 1 -type f -name '*.asg' -size +0c -print) || return
  target_row=$(dstq 'select count(*) from public.h1 where id = -1') || return
  printf '%s\n' "$state" >"$rd/boundary-$stage.json"
  printf 'feedback_at_initial_slot=%s\nworker_origins_unchanged=%s\nassignment_files=%s\ntarget_probe_rows=%s\n' \
    "$feedback" "$origins" "$assignments" "$target_row" >"$rd/boundary-$stage.txt"
  jq -e '.apply == false and .replay_lsn == "0/0"' <<<"$state" >/dev/null &&
    [[ $feedback == t && $origins == t && -z $assignments && $target_row == 0 ]] ||
    { log "receive boundary $stage failed at initial slot LSN $start_lsn"; return 1; }
  env_ "boundary_$stage" 1
}
for uri in PGCOPYDB_SOURCE_PGURI PGCOPYDB_TARGET_PGURI; do
  deadline=$((SECONDS + 120))
  # over TCP, because the entrypoint's init server listens on the socket only
  until rx sh -c "psql -XAtqc 'select 1' \"\$$uri\"" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || { log "$uri not ready"; exit 1; }
    sleep 1
  done
done

log "schema and seed"
if [[ $workload == H ]]; then
  podman exec bench-rel-src pgbench -i -q -s 10 -U postgres bench >"$rd/schema.log" 2>&1
else
  podman exec -i bench-rel-src psql -U postgres -d bench -Xq -v ON_ERROR_STOP=1 -f - <"$schema" >"$rd/schema.log" 2>&1
fi
podman cp "$rd/gen" bench-rel-runner:$W/gen

log "base clone (source quiesced)"
rx pgcopydb clone --dir $W/base --table-jobs 4 --index-jobs 4 >"$rd/clone.log" 2>&1
srcq "select c.oid, format('%I.%I', n.nspname, c.relname) from pg_class c
      join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'public'" >"$rd/relation-oids.txt"
if [[ $workload == T ]]; then
  trigger_state="select tgenabled from pg_trigger
                 where tgrelid = 'public.t_barrier'::regclass and tgname = 'bench_always'"
  source_trigger=$(srcq "$trigger_state")
  target_trigger=$(dstq "$trigger_state")
fi

log "init: follow until receives stream, then prefetch mode"
rx $W/gen/inner-rel.sh init | tee -a "$rd/run.env"
if ((parallel_t_control)); then
  [[ $source_trigger == A && $target_trigger == A ]] ||
    { log "the T control needs an ALWAYS trigger on both databases at initialization"; exit 1; }
  rx "$W/gen/inner-rel.sh" drop-t-trigger | tee "$rd/t-control.log"
  source_trigger=$(srcq "$trigger_state")
  target_trigger=$(dstq "$trigger_state")
  [[ -z $source_trigger && -z $target_trigger ]] ||
    { log "the T control still has a trigger"; exit 1; }
fi
if [[ $workload == T ]]; then
  env_ t_source_trigger "$source_trigger"
  env_ t_target_trigger "$target_trigger"
fi
ours="(slot_name = 'bench' or slot_name like 'bench\_w%')"
env_ slots "$(srcq "select count(*) from pg_replication_slots where $ours")"
env_ publications "$(srcq "select count(*) from pg_publication where pubname = 'bench' or pubname like 'bench\_%'")"
start_lsn=$(srcq "select min(confirmed_flush_lsn) from pg_replication_slots where $ours")
env_ start_lsn "$start_lsn"
env_ start_lsn_max "$(srcq "select max(confirmed_flush_lsn) from pg_replication_slots where $ours")"

echo idle >"$rd/phase"
BENCH_RUN_PID=$$ "$here/sample-rel.sh" "$rd" 2>>"$rd/sample.err" &
sampler=$!
mark() { run_interruptibly "$here/sample-rel.sh" --once "$rd" "$1" || log "mark $1 failed"; }
# pg_stat counters reach the view after the backend flushes them: wait until
# two reads a second apart agree
settle() {
  local q="select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0) from pg_stat_user_tables" a b
  a=$($1 "$q")
  for _ in 1 2 3 4 5 6 7 8 9 10; do sleep 1; b=$($1 "$q"); [[ $a == "$b" ]] && return 0; a=$b; done
  log "$1: pg_stat_user_tables still moving after 10 s"
}

run_live() {
  local replay flush_sql load_status=0
  log "live lag: rate $live_rate for $live_seconds seconds while follow applies"
  rx "$W/gen/inner-rel.sh" apply-on >"$rd/live-enable.log"
  podman exec -d -e "N=$n" -e "WW=$ww" -e "HT=$ht" \
    bench-rel-runner "$W/gen/inner-rel.sh" start >/dev/null
  rx "$W/gen/inner-rel.sh" wait-sender "$timeout_s"
  echo live >"$rd/phase"
  mark live_start
  # shellcheck disable=SC2086 # pgbench_args is a word list
  podman exec -w "$W/gen" bench-rel-load sh -c \
    "pgbench -n -c $clients -j 4 --random-seed=$seed -T $live_seconds --rate=$live_rate $pgbench_args \"\$PGCOPYDB_SOURCE_PGURI\"" \
    >"$rd/pgbench.log" 2>&1 &
  load_pid=$!
  printf '%s\n' 'epoch_s,source_flush_lsn,replay_lsn,apply_lag_bytes' >"$rd/live-lag.csv"
  while kill -0 "$load_pid" 2>/dev/null; do
    rx pgcopydb stream sentinel get --dir "$W/rel" --replay-lsn >"$rd/live-replay-lsn" 2>>"$rd/live-lag.log" || return 1
    IFS= read -r replay <"$rd/live-replay-lsn" || return 1
    [[ $replay =~ ^[0-9A-F]+/[0-9A-F]+$ ]] || { log "unreadable replay LSN for live lag"; return 1; }
    flush_sql="with flush(pos) as materialized (select pg_current_wal_flush_lsn())
               select extract(epoch from clock_timestamp()) || ',' || pos || ',$replay,' ||
                      case when '$replay'::pg_lsn > '0/0' then pg_wal_lsn_diff(pos, '$replay')::text else '' end
               from flush"
    srcq "$flush_sql" >>"$rd/live-lag.csv" || return 1
    sleep 3
  done
  wait "$load_pid" || load_status=$?
  load_pid=''
  ((load_status == 0)) || { log "live pgbench exited $load_status"; return "$load_status"; }
  mark live_end
  env_ live_tps "$(awk '$1 == "tps" && $2 == "=" { print $3; exit }' "$rd/pgbench.log")"
  env_ pgbench_txns "$(awk '/^number of transactions actually processed/ { print $NF }' "$rd/pgbench.log")"
  endpos=$(srcq 'select pg_current_wal_flush_lsn()')
  env_ endpos "$endpos"
  env_ wal_bytes "$(srcq "select pg_wal_lsn_diff('$endpos', '$start_lsn')::bigint")"
  rx "$W/gen/inner-rel.sh" endpos "$endpos"
  srcq vacuum >/dev/null && srcq checkpoint >/dev/null
  rx "$W/gen/inner-rel.sh" wait-live "$timeout_s" >>"$rd/run.env"
  grep -Fxq 'follow_rc=0' "$rd/run.env"
}

pgbench_args=$(tr '\n' ' ' <"$rd/gen/pgbench.args")
if ((live_rate)); then
  run_live
else
# a checkpoint first, so every run's backlog starts with the same full-page writes
srcq checkpoint >/dev/null
echo backlog >"$rd/phase"
mark backlog_start
log "backlog: $txns transactions, no consumer attached"
# shellcheck disable=SC2086 # pgbench_args is a word list
run_interruptibly podman exec -w $W/gen bench-rel-load sh -c \
  "pgbench -n -c $clients -j 4 --random-seed=$seed -t $((txns / clients)) $pgbench_args \"\$PGCOPYDB_SOURCE_PGURI\"" \
  >"$rd/pgbench.log" 2>&1
if ((receive_boundary)); then
  probe_xid=$(srcq "insert into public.h1(id,k,v,payload) values (-1,0,0,'receive boundary') returning xmin::text")
  [[ $probe_xid =~ ^[0-9]+$ ]] || { log "receive boundary insert returned no transaction ID"; exit 1; }
  env_ boundary_xid "$probe_xid"
fi
endpos=$(srcq 'select pg_current_wal_flush_lsn()')
settle srcq
mark backlog_end
env_ endpos "$endpos"
env_ wal_bytes "$(srcq "select pg_wal_lsn_diff('$endpos', '$(grep '^start_lsn=' "$rd/run.env" | cut -d= -f2)')::bigint")"
env_ pgbench_txns "$(awk '/^number of transactions actually processed/ { print $NF }' "$rd/pgbench.log" | cut -d/ -f1)"
if [[ $workload == T ]]; then
  env_ t_source_rows "$(srcq 'select count(*) from public.t_barrier')"
fi
rx $W/gen/inner-rel.sh endpos "$endpos"
# WAL past endpos, so every receive meets a record or keepalive beyond it
srcq vacuum >/dev/null && srcq checkpoint >/dev/null
if ((receive_boundary)); then check_receive_boundary before; fi

echo receive >"$rd/phase"
mark receive_start
if ((rl)); then
  # the drain's own failure is a validity rule, not a reason to skip cleanup
  log "receive phase: pg_recvlogical drains slot bench_rl to endpos $endpos"
  rx $W/gen/inner-rel.sh drain "$endpos" >>"$rd/run.env" || log "drain failed"
  mark receive_end
else
  log "receive phase: follow --resume with apply off, endpos $endpos"
  trace_env=()
  if ((trace_overlap)); then
    rx mkdir "$W/logs/timing"
    trace_env=(-e "PGCOPYDB_CDC_TIMING_DIR=$W/logs/timing")
  fi
  podman exec -d -e "N=$n" -e "WW=$ww" -e "HT=$ht" ${trace_env[@]+"${trace_env[@]}"} \
    bench-rel-runner $W/gen/inner-rel.sh start >/dev/null
  rx $W/gen/inner-rel.sh wait-receive "$timeout_s" >>"$rd/run.env" || { log "receive phase failed"; exit 1; }
  mark receive_end
  if [[ $mode == performance && $n -gt 1 ]]; then
    read_flush=$(rx pgcopydb stream sentinel get --dir "$W/rel" --flush-lsn)
    env_ recv_local_flush_lsn "$read_flush"
  fi
  if ((receive_boundary)); then
    check_receive_boundary after
    rx pgcopydb list spool --dir "$W/rel" --json >"$rd/boundary-spool.json"
    jq -e --arg xid "$probe_xid" '[.[] | select((.xid | tostring) == $xid)] | length == 1' \
      "$rd/boundary-spool.json" >/dev/null ||
      { log "receive boundary probe commit not found in the durable spool"; exit 1; }
    env_ boundary_commit 1
  fi

  echo apply >"$rd/phase"
  mark apply_start
  log "apply phase: sentinel set apply"
  rx $W/gen/inner-rel.sh apply-on >"$rd/apply-on.log" || { log "sentinel set apply failed"; exit 1; }
  IFS= read -r on <"$rd/apply-on.log"
  env_ apply_on_t "$on"
  rx $W/gen/inner-rel.sh wait-exit "$timeout_s" >>"$rd/run.env" || { log "apply phase failed"; exit 1; }
  settle dstq
  mark apply_end
  grep -q '^follow_rc=0$' "$rd/run.env" || { log "follow exited $(sed -n 's/^follow_rc=//p' "$rd/run.env")"; exit 1; }
fi
fi

if ((!rl)); then
  echo compare >"$rd/phase"
  # the control of F23: a target that no longer matches the source must fail compare
  [[ -n ${PRE_COMPARE_SQL:-} ]] && { log "PRE_COMPARE_SQL on the target"; dstq "$PRE_COMPARE_SQL" >"$rd/pre-compare.log"; }
  log "compare data"
  if rx pgcopydb compare data --dir $W/cmp >"$rd/compare.log" 2>&1; then env_ compare pass; else env_ compare fail; fi
  if [[ $workload == T ]]; then
    env_ t_target_rows "$(dstq 'select count(*) from public.t_barrier')"
  fi
  if ((receive_boundary)); then
    probe_rows=$(dstq "select count(*) from public.h1 where id = -1 and payload = 'receive boundary'")
    [[ $probe_rows == 1 ]] || { log "receive boundary probe did not converge"; exit 1; }
    env_ boundary_applied 1
  fi
fi
if kill "$sampler" 2>/dev/null; then wait "$sampler" || true; else env_ sampler dead; fi
sampler=''

log "stream cleanup"
cleanup_rc=0
rx $W/gen/inner-rel.sh cleanup || { cleanup_rc=$?; log "stream cleanup failed"; }
env_ cleanup_rc "$cleanup_rc"
both() { echo "$(srcq "$1"),$(dstq "$1")"; }
env_ slots_left "$(both 'select count(*) from pg_replication_slots')"
env_ publications_left "$(both 'select count(*) from pg_publication')"
env_ origins_left "$(both 'select count(*) from pg_replication_origin')"
# RL has no apply and no compare, so its validity list stands on the drain alone
((rl)) || grep -q '^compare=pass' "$rd/run.env" ||
  { log "compare data reported a difference: run disqualified"; exit 3; }
log "done"
