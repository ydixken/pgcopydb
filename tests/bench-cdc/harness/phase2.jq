def has_counts($names):
  . as $row | type == "object" and all($names[]; ($row[.] | type) == "number" and $row[.] >= 0);

def phase2_stats_are_complete($n):
  type == "object"
  and (.dispatcher | has_counts(["empty_index_s", "budget_s", "barrier_s", "cut_s", "assignment_syncs",
       "assignment_sync_s", "directory_syncs", "directory_sync_s", "map_peak", "rss_kib"]) and .rss_kib > 0)
  and (.workers | type) == "array"
  and (.workers | map(.worker)) == [range($n)]
  and all(.workers[]; has_counts(["target_commits", "idle_s", "wait_s", "forced_commits"]))
  and (.table_writers | type) == "array"
  and all(.table_writers[]; has_counts(["transactions"]) and .transactions > 0
          and (.relation | type) == "string" and .relation != "");

def overlap_is_complete:
  . as $row
  | if type != "object" or (.idle_wait_by_reason_worker_s | type) != "object" then false else
    (["empty_index", "budget", "barrier", "cut"] | map($row.idle_wait_by_reason_worker_s[.])) as $reasons
  | has_counts(["idle_total_worker_s", "idle_during_dispatcher_wait_worker_s",
                "idle_wait_while_oversized_worker_s", "oversized_in_flight_s", "oversized_spans"])
    and ($row.oversized_spans == ($row.oversized_spans | floor))
    and all($reasons[]; type == "number" and . >= 0)
    and ($row.idle_during_dispatcher_wait_worker_s - ($reasons | add) | fabs) <= 0.000001
    and $row.idle_wait_while_oversized_worker_s <= $row.idle_during_dispatcher_wait_worker_s
    and $row.idle_during_dispatcher_wait_worker_s <= $row.idle_total_worker_s
    and ($row | has("oversized_idle_share"))
    and (if $row.idle_during_dispatcher_wait_worker_s == 0 then $row.oversized_idle_share == null
         else ($row.oversized_idle_share | type) == "number"
           and ($row.oversized_idle_share - ($row.idle_wait_while_oversized_worker_s / $row.idle_during_dispatcher_wait_worker_s)
                | fabs) <= 0.000001 end)
    end;
