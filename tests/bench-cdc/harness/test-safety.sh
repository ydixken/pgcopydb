#!/usr/bin/env bash
# Exercise teardown with fake Podman operations, without using a container.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$PATH"
export BENCH_LOCK="$tmp/lock" IMAGE_BASE=base WANT_BASE=base IMAGE_CAND=cand WANT_CAND=cand
export PODMAN_CALLS="$tmp/calls" PODMAN_CASE=foreign
cat >"$tmp/podman" <<'MOCK'
#!/usr/bin/env bash
echo "$*" >>"$PODMAN_CALLS"
case "$*" in
  'ps -a '*)
    if [[ $PODMAN_CASE == foreign ]]; then echo bench-rel-src; fi ;;
  'machine ssh '*) echo 107374182400 ;;
  'machine list '*) echo '[]' ;;
  'network create '*) echo bench-rel-net ;;
  'network inspect bench-rel-net') echo '[{"id":"test-network-id"}]' ;;
  'volume create '*bench-rel-src-data) echo bench-rel-src-data ;;
  'volume create '*bench-rel-dst-data)
    if [[ $PODMAN_CASE == partial ]]; then exit 1; else echo bench-rel-dst-data; fi ;;
  'volume create '*bench-rel-work) echo bench-rel-work ;;
  'volume inspect '*|'network inspect '*bench-rel-net) cat "$BENCH_LOCK/owner" ;;
  'create --name bench-rel-src '*) echo test-source-id ;;
  'create --name bench-rel-dst '*) echo test-target-id ;;
  'pod create '*) echo test-pod-id ;;
  'create --name bench-rel-runner '*) exit 1 ;;
  'pod inspect test-pod-id')
    members='{"Id":"test-infra-id"}'
    if [[ $PODMAN_CASE == podforeign ]]; then members+=',{"Id":"foreign-container"}'; fi
    printf '[{"Id":"test-pod-id","InfraContainerID":"test-infra-id","Containers":[%s]}]\n' "$members" ;;
esac
MOCK
chmod +x "$tmp/podman"

if LABEL=foreign DST_CPUS=8 "$here/run-rel.sh" "$tmp/out" PERF-1 A >"$tmp/foreign.log" 2>&1; then
  echo "pre-existing objects did not abort the run" >&2
  exit 1
fi
grep -q 'objects exist before the run' "$tmp/foreign.log"
grep -Fxq 'full_size=1' "$tmp/out/foreign/run.env"
if grep -Eq '(^| )rm( |$)' "$PODMAN_CALLS"; then
  cat "$PODMAN_CALLS"
  echo "preflight attempted to remove pre-existing objects" >&2
  exit 1
fi
test ! -e "$BENCH_LOCK"

: >"$PODMAN_CALLS"
export PODMAN_CASE=partial
if LABEL=partial "$here/run-rel.sh" "$tmp/out" PERF-1 A >"$tmp/partial.log" 2>&1; then
  echo "failing volume creation did not abort the run" >&2
  exit 1
fi
diff -u <(printf '%s\n' 'volume rm bench-rel-src-data' 'network rm test-network-id') \
  <(grep -E '(^| )rm( |$)' "$PODMAN_CALLS")
test ! -e "$BENCH_LOCK"

for scenario in podforeign podowned; do
  : >"$PODMAN_CALLS"
  export PODMAN_CASE=$scenario
  if LABEL=$scenario "$here/run-rel.sh" "$tmp/out" PERF-1 A >"$tmp/$scenario.log" 2>&1; then
    echo "failing runner creation did not abort the run" >&2
    exit 1
  fi
  grep -Fxq 'rm -f -t 5 test-source-id' "$PODMAN_CALLS"
  grep -Fxq 'rm -f -t 5 test-target-id' "$PODMAN_CALLS"
  if [[ $scenario == podforeign ]]; then
    if grep -q '^pod rm ' "$PODMAN_CALLS"; then
      echo "attempted to remove a pod with a foreign container" >&2
      exit 1
    fi
  else
    grep -Fxq 'pod rm -f -t 5 test-pod-id' "$PODMAN_CALLS"
  fi
  test ! -e "$BENCH_LOCK"
done
echo 'PASS: guarded preflight, exact-ID teardown and partial-creation recovery'
