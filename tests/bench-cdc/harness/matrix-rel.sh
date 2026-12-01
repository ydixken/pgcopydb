#!/usr/bin/env bash
# Every run of ORDER (default order-<WORKLOAD>.txt), in that order. A valid full-size run of the
# order line's variant and workload is skipped, so the matrix resumes; any other
# run directory is moved aside to <label>.prev-<epoch> and the run starts again.
# Usage: matrix-rel.sh OUTDIR WORKLOAD [ORDER]   (environment: BENCH_LOCK)
set -euo pipefail

out=${1:?usage: matrix-rel.sh OUTDIR WORKLOAD [ORDER]}
workload=${2:?usage: matrix-rel.sh OUTDIR WORKLOAD [ORDER]}
here=$(cd "$(dirname "$0")" && pwd)
order=${3:-$here/order-$workload.txt}
: "${BENCH_LOCK:?matrix-rel.sh: set BENCH_LOCK to the shared podman lock directory}"
[[ -f $order ]] || { echo "matrix-rel.sh: no $order" >&2; exit 2; }
# IMAGE_V27 and WANT_V27 are inputs of the V27 variants, like the four of BASE-1 and CAND-1
[[ -z ${TXNS:-}${SEED:-}${CLIENTS:-}${LABEL:-}${SRC_CPUS:-}${DST_CPUS:-}${POD_CPUS:-}${PG_IMAGE:-}${IMAGE_V26:-}${STAGE0:-}${BIG_IN:-}${PRE_COMPARE_SQL:-}${T_DROP_TRIGGER:-}${RECEIVE_BOUNDARY:-}${TRACE_OVERLAP:-}${LIVE_RATE:-}${LIVE_SECONDS:-}${LIVE_REFERENCE_TPS:-} ]] || {
  echo "matrix-rel.sh: unset workload, quota, label and control overrides" >&2
  exit 2
}
order_columns=$(awk '
  /^[[:space:]]*(#|$)/ { next }
  $1 !~ /^[A-Za-z0-9][A-Za-z0-9._-]*$/ || seen[$1]++ { exit 2 }
  NF != 2 && (NF != 3 || $2 !~ /^PERF-(1|2|4|8|16)$/ || $3 !~ /^(2|8)$/) { exit 2 }
  columns != 0 && columns != NF { exit 2 }
  { columns = NF }
  END { if (!columns) exit 2; print columns }
  ' "$order") || { echo "matrix-rel.sh: invalid or duplicate order entries in $order" >&2; exit 2; }
candidate_id=''
profile_args=()
if [[ $order_columns == 3 ]]; then
  : "${IMAGE_CAND:?set IMAGE_CAND}" "${WANT_CAND:?set WANT_CAND}"
  candidate_id=$(podman image inspect -f '{{.Id}}' "$IMAGE_CAND")
  [[ -n $candidate_id ]] || { echo "matrix-rel.sh: candidate image identity missing" >&2; exit 2; }
  profile_args=(phase2)
fi

matches_cell() {
  jq -e -L "$here" --arg v "$variant" --arg w "$workload" --argjson cpu "$cpu" --arg host "$OSTYPE" \
    --arg image "$candidate_id" --arg version "${WANT_CAND:-}" '
    include "phase2";
    .valid == true and .variant == $v and .workload == $w and .full_size == 1 and .dst_cpus == $cpu
    and (if $image == "" then .bench_profile == null
      else .image_id == $image and .image_cand_id == $image and .pgcopydb == $version and .follow_mode == "performance"
        and .bench_profile == "phase2" and .n == ($v | ltrimstr("PERF-") | tonumber)
        and .src_cpus == 4 and .pod_cpus == 8
        and (.host_cpu_limit == 400 or ((($host | startswith("darwin")) | not) and .host_cpu_limit == "off"))
        and (if $v == "PERF-1" then .trace_overlap == 0 and .overlap_status == "not_applicable" and .phase2_stats == null
             else .n as $n | .trace_overlap == 1 and .overlap_status == "complete"
               and (.phase2_stats | phase2_stats_are_complete($n) and (.overlap | overlap_is_complete)) end)
      end)
    ' "$rd/result.json" >/dev/null 2>&1
}
mkdir -p "$out"
failed=0
while read -r label variant cpu; do
  [[ -z $label || $label == \#* ]] && continue
  cpu=${cpu:-2}
  rd=$out/$label
  if matches_cell; then
    echo "matrix-rel.sh: $label is valid, skipped"
    continue
  fi
  [[ -e $rd ]] && mv "$rd" "$rd.prev-$(date +%s)"
  echo "matrix-rel.sh: $label $variant $workload, $cpu target CPUs"
  if ! LABEL=$label DST_CPUS=$cpu IMAGE_CAND=${candidate_id:-${IMAGE_CAND:-}} \
       "$here/run-rel.sh" "$out" "$variant" "$workload" ${profile_args[@]+"${profile_args[@]}"} </dev/null; then
    echo "matrix-rel.sh: $label failed" >&2; failed=$((failed + 1))
  elif ! matches_cell; then
    echo "matrix-rel.sh: $label exited 0 but did not produce a valid result for this cell" >&2; failed=$((failed + 1))
  fi
done <"$order"
echo "matrix-rel.sh: done, $failed runs failed or not valid"
((failed == 0))
