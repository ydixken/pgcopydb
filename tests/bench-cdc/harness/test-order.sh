#!/usr/bin/env bash
# Check the Phase 2 order files and result grouping without running Podman.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for workload in A B H U T; do
  awk -v prefix="P2-$workload-" '
    /^#/ { next }
    NF != 3 || index($1, prefix) != 1 || seen[$1]++ { exit 2 }
    { n[$2, $3]++ }
    END {
      if (NR != 39) exit 1
      for (i = 1; i <= 16; i *= 2) {
        want = (i == 1 || i == 8) ? 5 : 3
        if (n["PERF-" i, 2] != want || n["PERF-" i, 8] != want) exit 1
      }
    }
  ' "$here/order-P2-$workload.txt"
done

cp "$here/matrix-rel.sh" "$here/phase2.jq" "$tmp/"
cat >"$tmp/podman" <<'MOCK'
#!/usr/bin/env bash
echo exact-image-id
MOCK
cat >"$tmp/run-rel.sh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
mkdir -p "$1/$LABEL"
trace=0
[[ ${4:-} != phase2 || $2 == PERF-1 ]] || trace=1
jq -n --arg v "$2" --arg w "$3" --arg p "${4:-}" --argjson trace "$trace" \
  --argjson cpu "$DST_CPUS" --arg image "$IMAGE_CAND" '
  {valid:true, variant:$v, workload:$w, full_size:1, dst_cpus:$cpu, image_id:$image, host_cpu_limit:400,
   image_cand_id:$image, pgcopydb:"exact-version", follow_mode:"performance",
   n:($v | ltrimstr("PERF-") | tonumber), src_cpus:4, pod_cpus:8,
   bench_profile:(if $p == "" then null else $p end), trace_overlap:$trace,
   overlap_status:(if $trace == 1 then "complete" else "not_applicable" end),
   phase2_stats:(if $trace == 1 then {
      dispatcher:{empty_index_s:0,budget_s:0,barrier_s:0,cut_s:0,assignment_syncs:1,
        assignment_sync_s:0,directory_syncs:1,directory_sync_s:0,map_peak:1,rss_kib:100},
      workers:[range($v | ltrimstr("PERF-") | tonumber) | {worker:.,target_commits:1,idle_s:0,wait_s:0,forced_commits:0}],
      table_writers:[], overlap:{oversized_idle_share:null, idle_total_worker_s:0,
        idle_during_dispatcher_wait_worker_s:0, idle_wait_by_reason_worker_s:{empty_index:0,budget:0,barrier:0,cut:0},
        idle_wait_while_oversized_worker_s:0, oversized_in_flight_s:0, oversized_spans:0}} else null end),
   txns:12, receive_s:3, apply_s:2}
' >"$1/$LABEL/result.json"
MOCK
chmod +x "$tmp/podman" "$tmp/run-rel.sh"
printf '%s\n' 'r2 PERF-8 2' 'r8 PERF-8 8' 'baseline PERF-1 8' >"$tmp/order"
export PATH="$tmp:$PATH" BENCH_LOCK="$tmp/lock" IMAGE_CAND=alias WANT_CAND=exact-version
"$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
jq -e '.dst_cpus == 2 and .image_id == "exact-image-id"' "$tmp/out/r2/result.json" >/dev/null
jq -e '.dst_cpus == 8 and .image_id == "exact-image-id" and .bench_profile == "phase2"
  and .trace_overlap == 1 and .overlap_status == "complete"' "$tmp/out/r8/result.json" >/dev/null
jq -e '.bench_profile == "phase2" and .trace_overlap == 0 and .overlap_status == "not_applicable"' \
  "$tmp/out/baseline/result.json" >/dev/null
"$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
test "$(grep -c 'is valid, skipped' "$tmp/log")" -eq 3
failed_entry=0
for alteration in '.bench_profile = null' '.phase2_stats.overlap = null' '.trace_overlap = 0' \
    '.phase2_stats.overlap = {}' 'del(.phase2_stats.overlap.idle_during_dispatcher_wait_worker_s)' \
    '.phase2_stats.overlap.idle_during_dispatcher_wait_worker_s = 1' \
    'del(.phase2_stats.dispatcher)' 'del(.phase2_stats.workers)' 'del(.phase2_stats.table_writers)' \
    '.dst_cpus = 2' '.src_cpus = 3' '.image_id = "wrong"' '.image_cand_id = "wrong"' '.n = 4'; do
  jq "$alteration" "$tmp/out/r8/result.json" >"$tmp/change.json"
  mv "$tmp/change.json" "$tmp/out/r8/result.json"
  "$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
  grep -q '^matrix-rel.sh: r8 PERF-8 A, 8 target CPUs' "$tmp/log"
  jq -e '.dst_cpus == 8 and .src_cpus == 4 and .image_id == "exact-image-id"
    and .bench_profile == "phase2" and .trace_overlap == 1 and .phase2_stats.overlap != null' \
    "$tmp/out/r8/result.json" >/dev/null
  mv "$tmp/out"/r8.prev-* "$tmp/archive-$((++failed_entry))"
done
mkdir -p "$tmp/out/ordinary"
jq 'del(.bench_profile) | .trace_overlap = 0' "$tmp/out/r8/result.json" >"$tmp/out/ordinary/result.json"
REF_VARIANT=PERF-1 "$here/report-rel.sh" "$tmp/out" >"$tmp/report"
grep -q 'target CPUs 2, candidate exact-image-id.*valid runs 1' "$tmp/report"
grep -q 'target CPUs 8, candidate exact-image-id.*valid runs 2' "$tmp/report"
grep -q 'target CPUs 8, candidate exact-image-id.*valid runs 1' "$tmp/report"
grep -q 'ratio PERF-8/PERF-1: medians' "$tmp/report"
printf '%s\n' 'legacy PERF-8' >"$tmp/legacy-order"
"$tmp/matrix-rel.sh" "$tmp/legacy-out" A "$tmp/legacy-order" >"$tmp/log"
jq -e '.bench_profile == null and .trace_overlap == 0 and .dst_cpus == 2' \
  "$tmp/legacy-out/legacy/result.json" >/dev/null
"$tmp/matrix-rel.sh" "$tmp/legacy-out" A "$tmp/legacy-order" >"$tmp/log"
grep -q 'legacy is valid, skipped' "$tmp/log"
echo 'PASS: phase 2 schedule, CPU/image/profile-aware reuse and common PERF-1 reference'
