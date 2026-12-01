#!/usr/bin/env bash
# Exercise the result oracle from captured-format marks and run metadata.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cat >"$tmp/run.env" <<'ENV'
variant=PERF-8
workload=A
n=8
follow_mode=performance
endpos=0/1000
rc=0
follow_rc=0
compare=pass
wal_bytes=25000
txns=12
pgbench_txns=12
slots_left=0,0
publications_left=0,0
origins_left=0,0
cleanup_rc=0
host_cpu_limit=off
cpus=src:4,dst:8,pod:8
follow_start=20
recv_close_n=1
recv_close_n_total=1
recv_close_t=24
recv_flush_lsns=0/0400
recv_local_flush_lsn=0/1000
apply_on_t=25
apply_wake_first_t=26
apply_end_n=1
apply_end_t=29
apply_supervisor_endpos=0/1000
spool_segments=1
init_senders=1
slots=1
init_origins=8
apply_pse_n=8
worker_end_ids=0,1,2,3,4,5,6,7
receive_boundary=1
boundary_before=1
boundary_after=1
boundary_commit=1
boundary_applied=1
ENV
for phase in receive apply; do
  for role in src dst run; do
    printf '0,%s_start,%s,cpu_usec,-,1000000\n' "$phase" "$role"
    printf '0,%s_end,%s,cpu_usec,-,2000000\n' "$phase" "$role"
  done
done >"$tmp/marks.csv"
cat >>"$tmp/marks.csv" <<'CSV'
0,backlog_start,src,rows,-,8
0,backlog_end,src,rows,-,20
0,receive_start,dst,rows,-,8
0,receive_end,dst,rows,-,8
0,apply_start,dst,rows,-,8
0,apply_end,dst,rows,-,20
CSV

"$here/result-rel.sh" "$tmp" | jq -e '.valid and .receive_s == 4 and .apply_s == 4' >/dev/null
echo 'recv_local_flush_lsn=0/FF0' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false' >/dev/null
echo 'recv_local_flush_lsn=0/1000' >>"$tmp/run.env"
echo 'boundary_after=0' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false' >/dev/null
echo 'boundary_after=1' >>"$tmp/run.env"
echo 'worker_end_ids=0,1,2,3,4,5,6' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false' >/dev/null
printf '%s\n' 'worker_end_ids=0,1,2,3,4,5,6,7' 'apply_supervisor_endpos=0/FF0' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false' >/dev/null

mkdir -p "$tmp/logs" "$tmp/rel/cdc" "$tmp/bin"
cat >"$tmp/bin/date" <<'MOCK'
#!/usr/bin/env bash
echo 29
MOCK
cat >"$tmp/bin/du" <<'MOCK'
#!/usr/bin/env bash
echo '42 fixture'
MOCK
chmod +x "$tmp/bin/date" "$tmp/bin/du"
cat >"$tmp/logs/follow.log" <<'LOG'
2026-11-30 14:00:00.000 52 INFO Worker stats: worker=0 target_commits=0
2026-11-30 14:00:00.000 53 INFO Worker stats: worker=1 target_commits=0
2026-11-30 14:00:01.000 50 INFO The pgcopydb sentinel has enabled applying changes
2026-11-30 14:00:02.000 54 INFO Worker stats: worker=0 target_commits=1 idle_s=1 wait_s=0 forced_commits=0
2026-11-30 14:00:02.100 55 INFO Worker stats: worker=1 target_commits=0 idle_s=1 wait_s=0 forced_commits=0
2026-11-30 14:00:02.200 50 INFO Follow mode is now done, 2 WAL workers reached endpos 0/1000, cut 0/1000, replay_lsn 0/1000
LOG
echo '0 30' >"$tmp/logs/follow.rc"
PATH="$tmp/bin:$PATH" N=2 WW=1 W="$tmp" PGCOPYDB_FOLLOW_MODE=performance \
  "$here/inner-rel.sh" wait-exit 1 >"$tmp/worker-stats"
grep -Fxq 'apply_pse_n=2' "$tmp/worker-stats"
printf '%s\n' '16840|public.t_barrier' >"$tmp/relation-oids.txt"
sed '$d' "$tmp/logs/follow.log" >"$tmp/follow.tmp"
cat >>"$tmp/follow.tmp" <<'LOG'
2026-11-30 14:00:02.150 56 INFO Dispatcher stats: empty_index_s=0.015000 budget_s=0.010000 barrier_s=0.020000 cut_s=0.000000 assignment_syncs=3 assignment_sync_s=0.008400 directory_syncs=1 directory_sync_s=0.000200 map_peak=20 rss_kib=1408
2026-11-30 14:00:02.150 56 INFO Dispatcher table writers: oid=16840 transactions=4
LOG
mv "$tmp/follow.tmp" "$tmp/logs/follow.log"
printf '%s\n' 'n=2' 'apply_pse_n=2' 'apply_supervisor_endpos=0/1000' 'worker_end_ids=0,1' \
  'init_origins=2' 'receive_boundary=0' 'workload=T' 't_drop_trigger=0' \
  't_source_trigger=A' 't_target_trigger=A' 't_source_rows=4' 't_target_rows=4' 'expect_phase2_stats=1' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '
  .valid and .phase2_stats.dispatcher.barrier_s == 0.02 and .phase2_stats.dispatcher.assignment_syncs == 3
  and (.phase2_stats.workers | map({worker, target_commits})) == [{worker:0,target_commits:1},{worker:1,target_commits:0}]
  and .phase2_stats.table_writers == [{oid:16840,relation:"public.t_barrier",transactions:4}]
' >/dev/null
printf '%s\n' 't_drop_trigger=1' 't_source_trigger=' 't_target_trigger=' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false and (.disqualified | any(contains("barrier seconds")))' >/dev/null
sed 's/barrier_s=0.020000/barrier_s=0.000000/' "$tmp/logs/follow.log" >"$tmp/follow.tmp"
mv "$tmp/follow.tmp" "$tmp/logs/follow.log"
"$here/result-rel.sh" "$tmp" | jq -e '.valid and .phase2_stats.dispatcher.barrier_s == 0' >/dev/null
printf '%s\n' 'workload=A' 'variant=PERF-2' 'bench_profile=phase2' 'trace_overlap=1' \
  'full_size=1' 'src_cpus=4' 'dst_cpus=8' 'pod_cpus=8' 'image_v26=base' 'image_v27=legacy' \
  'stage0=fixture' 'big_in=100000' >>"$tmp/run.env"
sed '/^n=8$/d' "$tmp/run.env" >"$tmp/parallel.env"
mv "$tmp/parallel.env" "$tmp/run.env"
trace_refused() {
  "$here/result-rel.sh" "$tmp" | jq -e '.valid == false and .overlap_status == "missing"
    and (.disqualified | any(contains("overlap trace incomplete")))' >/dev/null
}
trace_refused
mkdir "$tmp/logs/timing"
for role in dispatcher-56 worker-0-54 worker-1-55; do
  case $role in
    dispatcher-*) printf 'g19-v1\tdispatcher\t0\t56\n' ;;
    worker-0-*) printf 'g19-v1\tworker\t0\t54\n' ;;
    worker-1-*) printf 'g19-v1\tworker\t1\t55\n' ;;
  esac >"$tmp/logs/timing/$role.tsv"
done
# An exhausted producer leaves an otherwise usable prefix without a footer.
printf 'idle\t0\t1000000\n' >>"$tmp/logs/timing/worker-0-54.tsv"
trace_refused
for file in "$tmp"/logs/timing/*.tsv; do printf 'done\n' >>"$file"; done
"$here/result-rel.sh" "$tmp" | jq -e '.valid and .full_size == 1 and .overlap_status == "complete"
  and .phase2_stats.overlap.oversized_idle_share == null' >/dev/null
printf 'g19-v1\tdispatcher\t0\t56\nwait\tempty_index\t0\t1000000\ndone\n' >"$tmp/logs/timing/dispatcher-56.tsv"
printf 'g19-v1\tworker\t1\t55\nlarge\t0\t500000\ndone\n' >"$tmp/logs/timing/worker-1-55.tsv"
"$here/result-rel.sh" "$tmp" | jq -e '.valid and .phase2_stats.overlap.oversized_idle_share == 0.5' >/dev/null
printf '%s\n' 'trace_overlap=0' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false and (.disqualified | any(contains("measurement profile")))' >/dev/null
sed '$d' "$tmp/run.env" >"$tmp/parallel.env"
mv "$tmp/parallel.env" "$tmp/run.env"
printf '%s\n' 'contended=1' 'others=another_job' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false and .contended and .overlap_status == "complete"' >/dev/null
echo 'contended=0' >>"$tmp/run.env"
printf '%s\n' 'variant=PERF-1' 'n=1' 'init_origins=1' 'trace_overlap=0' 'recv_flush_lsns=0/1000' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid and .full_size == 1 and .overlap_status == "not_applicable"
  and .phase2_stats == null' >/dev/null
printf '%s\n' 'bench_profile=' 'variant=PERF-8' >>"$tmp/run.env"
printf '%s\n' 'workload=A' 'n=8' 'init_origins=8' 'live_rate=120' 'live_tps=115' 'live_reference_tps=100' \
  'live_seconds=15' >>"$tmp/run.env"
printf '%s\n' '0,live_start,run,cpu_usec,-,1000000' '0,live_end,run,cpu_usec,-,2000000' >>"$tmp/marks.csv"
cat >"$tmp/live-lag.csv" <<'CSV'
epoch_s,source_flush_lsn,replay_lsn,apply_lag_bytes
15000.125,0/1100,0/0,
15003.412,0/1200,0/1100,256
15006.412,0/1300,0/1100,512
CSV
"$here/result-rel.sh" "$tmp" | jq -e '.valid and (.live_lag | length) == 3 and .live_lag[2].apply_lag_bytes == 512' >/dev/null
echo 'live_tps=99' >>"$tmp/run.env"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false and (.disqualified | any(contains("reference TPS")))' >/dev/null
echo 'live_tps=115' >>"$tmp/run.env"
printf '%s\n' '15003.412,0/1800,0/1700,256' >>"$tmp/live-lag.csv"
"$here/result-rel.sh" "$tmp" | jq -e '.valid == false and (.disqualified | any(contains("out-of-order")))' >/dev/null
echo 'PASS: single-slot topology, worker completion, endpos and phase times'
