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

cp "$here/matrix-rel.sh" "$tmp/"
cat >"$tmp/podman" <<'MOCK'
#!/usr/bin/env bash
echo exact-image-id
MOCK
cat >"$tmp/run-rel.sh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
mkdir -p "$1/$LABEL"
jq -n --arg v "$2" --arg w "$3" --argjson cpu "$DST_CPUS" --arg image "$IMAGE_CAND" '
  {valid:true, variant:$v, workload:$w, full_size:1, dst_cpus:$cpu, image_id:$image,
   image_cand_id:$image, pgcopydb:"exact-version", follow_mode:"performance",
   txns:12, receive_s:3, apply_s:2}
' >"$1/$LABEL/result.json"
MOCK
chmod +x "$tmp/podman" "$tmp/run-rel.sh"
printf '%s\n' 'r2 PERF-8 2' 'r8 PERF-8 8' >"$tmp/order"
export PATH="$tmp:$PATH" BENCH_LOCK="$tmp/lock" IMAGE_CAND=alias WANT_CAND=exact-version
"$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
jq -e '.dst_cpus == 2 and .image_id == "exact-image-id"' "$tmp/out/r2/result.json" >/dev/null
jq -e '.dst_cpus == 8 and .image_id == "exact-image-id"' "$tmp/out/r8/result.json" >/dev/null
"$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
test "$(grep -c 'is valid, skipped' "$tmp/log")" -eq 2
printf '%s\n' '{"valid":true,"variant":"PERF-8","workload":"A","full_size":1,"dst_cpus":2,"image_id":"wrong"}' \
    >"$tmp/out/r8/result.json"
"$tmp/matrix-rel.sh" "$tmp/out" A "$tmp/order" >"$tmp/log"
grep -q 'r8 PERF-8 A, 8 target CPUs' "$tmp/log"
jq -e '.dst_cpus == 8 and .image_id == "exact-image-id"' "$tmp/out/r8/result.json" >/dev/null
"$here/report-rel.sh" "$tmp/out" >"$tmp/report"
grep -q 'target CPUs 2, candidate exact-image-id.*valid runs 1' "$tmp/report"
grep -q 'target CPUs 8, candidate exact-image-id.*valid runs 1' "$tmp/report"
echo 'PASS: exact schedule counts, CPU/image-aware resume and separate reporting'
