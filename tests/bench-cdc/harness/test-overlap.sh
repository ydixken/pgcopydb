#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
printf '%s\n' $'g19-v1\tdispatcher\t0\t30' $'wait\tempty_index\t1000000\t3000000' \
  $'wait\tbarrier\t4000000\t8000000' 'done' >"$tmp/dispatcher-30.tsv"
printf '%s\n' $'g19-v1\tworker\t0\t31' $'idle\t0\t2000000' $'large\t1500000\t3500000' \
  $'idle\t5000000\t9000000' 'done' >"$tmp/worker-0-31.tsv"
printf '%s\n' $'g19-v1\tworker\t1\t32' $'idle\t2000000\t5000000' $'large\t3000000\t6000000' \
  $'idle\t7000000\t8000000' 'done' >"$tmp/worker-1-32.tsv"
python3 "$here/overlap-rel.py" "$tmp" 2 | jq -e '
  .idle_total_worker_s == 10 and .idle_during_dispatcher_wait_worker_s == 7
  and .idle_wait_by_reason_worker_s == {empty_index:2,budget:0,barrier:5,cut:0}
  and .idle_wait_while_oversized_worker_s == 3.5 and .oversized_in_flight_s == 4.5
  and .oversized_spans == 2 and .oversized_idle_share == 0.5
' >/dev/null

printf '%s\n' $'g19-v1\tdispatcher\t0\t30' 'done' >"$tmp/dispatcher-30.tsv"
python3 "$here/overlap-rel.py" "$tmp" 2 | jq -e '
  .idle_during_dispatcher_wait_worker_s == 0 and .oversized_idle_share == null
' >/dev/null
printf 'idle\t8000000\t9000000\n' >>"$tmp/worker-1-32.tsv"
if python3 "$here/overlap-rel.py" "$tmp" 2 >"$tmp/result" 2>"$tmp/refusal"; then
  echo 'expected rejection of a malformed trace' >&2
  exit 1
fi
grep -q 'completion' "$tmp/refusal"
[[ ! -s $tmp/result ]]
echo 'PASS: exact worker-idle overlap, zero denominator and trace refusal'
