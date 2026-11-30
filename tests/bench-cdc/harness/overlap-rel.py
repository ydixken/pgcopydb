#!/usr/bin/env python3
"""Measure the overlap of monotonic dispatcher and worker intervals."""

import argparse
from heapq import merge
import json
from pathlib import Path
import re


WAIT_REASONS = ("empty_index", "budget", "barrier", "cut")
MICROSECONDS = 1_000_000


def read_trace(path, role, index, pid):
    intervals = {reason: [] for reason in WAIT_REASONS} if role == "dispatcher" else {
        "idle": [], "large": []
    }
    previous_wait_end = 0
    with path.open(encoding="ascii") as trace:
        if trace.readline() != f"g19-v1\t{role}\t{index}\t{pid}\n":
            raise ValueError(f"{path.name} has an invalid header")
        for line in trace:
            if line == "done\n" and not trace.read(1):
                return intervals
            if line.startswith("done"):
                break
            fields = line.rstrip("\n").split("\t")
            if role == "dispatcher" and len(fields) == 4 and fields[0] == "wait":
                _, kind, start, end = fields
            elif role == "worker" and len(fields) == 3:
                kind, start, end = fields
            else:
                raise ValueError(f"{path.name} has an invalid interval")
            if kind not in intervals or not start.isdecimal() or not end.isdecimal():
                raise ValueError(f"{path.name} has an invalid interval")
            start, end = int(start), int(end)
            group = intervals[kind]
            previous_end = previous_wait_end if role == "dispatcher" else (group[-1][1] if group else 0)
            if not previous_end <= start <= end:
                raise ValueError(f"{path.name} has an out-of-order interval")
            group.append((start, end))
            if role == "dispatcher":
                previous_wait_end = end
    raise ValueError(f"{path.name} is missing a final completion marker")


def intersect(left, right):
    left, right = iter(left), iter(right)
    a, b = next(left, None), next(right, None)
    while a is not None and b is not None:
        start = max(a[0], b[0])
        end = min(a[1], b[1])
        if start < end:
            yield start, end
        if a[1] < b[1]:
            a = next(left, None)
        else:
            b = next(right, None)


def union(intervals):
    current = None
    for start, end in intervals:
        if current is not None and start > current[1]:
            yield current
            current = None
        current = (start, end) if current is None else (current[0], max(end, current[1]))
    if current is not None:
        yield current


def duration(intervals):
    return sum(end - start for start, end in intervals)


def measure(directory, worker_count):
    dispatch = None
    workers = {}
    pids = set()
    for path in sorted(directory.glob("*.tsv")):
        worker = re.fullmatch(r"worker-(0|[1-9][0-9]*)-([1-9][0-9]*)\.tsv", path.name)
        dispatcher = re.fullmatch(r"dispatcher-([1-9][0-9]*)\.tsv", path.name)
        if worker and int(worker[1]) not in workers:
            index, pid = map(int, worker.groups())
            workers[index] = read_trace(path, "worker", index, pid)
        elif dispatcher and dispatch is None:
            pid = int(dispatcher[1])
            dispatch = read_trace(path, "dispatcher", 0, pid)
        else:
            raise ValueError(f"unexpected or duplicate trace {path.name}")
        if pid in pids:
            raise ValueError(f"duplicate process in trace {path.name}")
        pids.add(pid)
    if dispatch is None or set(workers) != set(range(worker_count)):
        raise ValueError("expected one dispatcher trace and one trace per worker")

    in_flight = list(union(merge(*(worker["large"] for worker in workers.values()))))
    by_reason = dict.fromkeys(WAIT_REASONS, 0)
    total_idle = 0
    idle_while_oversized = 0
    for worker in workers.values():
        idle = worker["idle"]
        total_idle += duration(idle)
        for reason, waits in dispatch.items():
            overlap = list(intersect(idle, waits))
            by_reason[reason] += duration(overlap)
            idle_while_oversized += duration(intersect(overlap, in_flight))
    idle_while_waiting = sum(by_reason.values())
    return {
        "idle_total_worker_s": total_idle / MICROSECONDS,
        "idle_during_dispatcher_wait_worker_s": idle_while_waiting / MICROSECONDS,
        "idle_wait_by_reason_worker_s": {
            reason: elapsed / MICROSECONDS for reason, elapsed in by_reason.items()
        },
        "idle_wait_while_oversized_worker_s": idle_while_oversized / MICROSECONDS,
        "oversized_in_flight_s": duration(in_flight) / MICROSECONDS,
        "oversized_spans": sum(len(worker["large"]) for worker in workers.values()),
        "oversized_idle_share": idle_while_oversized / idle_while_waiting if idle_while_waiting else None,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("workers", type=int)
    args = parser.parse_args()
    if args.workers < 2:
        parser.error("at least two parallel workers are required")
    try:
        print(json.dumps(measure(args.directory, args.workers)))
    except (OSError, ValueError) as error:
        parser.exit(1, f"overlap-rel: {error}\n")
