"""Measure two DNS burst rules and optionally a user-supplied correlator."""

import argparse
import csv
import ctypes
import gzip
import importlib
import math
import sys
import time
from collections import defaultdict, deque
from itertools import islice
from pathlib import Path


def tumbling(window, threshold):
    counts = {}

    def update(timestamp, source, destination):
        bucket = timestamp // window
        previous, count = counts.get(source, (bucket, 0))
        count = count + 1 if previous == bucket else 1
        counts[source] = (bucket, count)
        return count == threshold

    return update


def sliding(window, threshold):
    timestamps = defaultdict(lambda: deque(maxlen=threshold))

    def update(timestamp, source, destination):
        queue = timestamps[source]
        while queue and queue[0] <= timestamp - window:
            queue.popleft()
        was_above = len(queue) == threshold
        queue.append(timestamp)
        return not was_above and len(queue) == threshold

    return update


def measure(path, count, update, target_eps):
    latencies = []
    observed = 0
    alerts = 0
    previous_timestamp = -1
    start = time.perf_counter_ns()
    with gzip.open(path, "rt", encoding="utf-8") as source:
        for observed, line in enumerate(islice(source, count), 1):
            raw_time, host, destination = line.rstrip("\r\n").split(",")
            timestamp = int(raw_time)
            if timestamp < previous_timestamp:
                raise ValueError(f"Timestamps are out of order at record {observed}")
            previous_timestamp = timestamp
            if target_eps and (observed - 1) % 500 == 0:
                delay_ns = start + (observed - 1) * 1_000_000_000 // target_eps - time.perf_counter_ns()
                if delay_ns > 0:
                    time.sleep(delay_ns / 1_000_000_000)
            if observed % 1024 == 0:
                before = time.perf_counter_ns()
                alerted = update(timestamp, host, destination)
                latencies.append(time.perf_counter_ns() - before)
            else:
                alerted = update(timestamp, host, destination)
            alerts += bool(alerted)
    if observed != count:
        raise ValueError(f"Expected {count} events, received {observed}")
    elapsed = (time.perf_counter_ns() - start) / 1_000_000_000
    latencies.sort()
    p99 = latencies[math.ceil(0.99 * len(latencies)) - 1] / 1000 if latencies else ""
    return elapsed, alerts, p99, len(latencies)


def peak_rss_bytes():
    if sys.platform == "win32":
        class MemoryCounters(ctypes.Structure):
            _fields_ = [("size", ctypes.c_uint32), ("page_faults", ctypes.c_uint32)] + [
                (name, ctypes.c_size_t) for name in (
                    "peak_working_set", "working_set", "peak_paged_pool", "paged_pool",
                    "peak_nonpaged_pool", "nonpaged_pool", "pagefile", "peak_pagefile",
                )
            ]

        counters = MemoryCounters()
        counters.size = ctypes.sizeof(counters)
        get_process = ctypes.windll.kernel32.GetCurrentProcess
        get_process.restype = ctypes.c_void_p
        get_memory = ctypes.windll.psapi.GetProcessMemoryInfo
        get_memory.argtypes = [ctypes.c_void_p, ctypes.POINTER(MemoryCounters), ctypes.c_uint32]
        if not get_memory(get_process(), ctypes.byref(counters), counters.size):
            raise ctypes.WinError()
        return counters.peak_working_set
    import resource

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--count", type=int, default=40_821_591)
    parser.add_argument("--window", type=int, default=60)
    parser.add_argument("--threshold", type=int, default=100)
    parser.add_argument("--eps", type=int, default=0)
    parser.add_argument("--custom-module", help="Python module exposing build(window, threshold) -> update(timestamp, source, destination)")
    parser.add_argument("--algorithm", choices=("tumbling", "sliding", "custom"), default="tumbling")
    args = parser.parse_args()
    if min(args.count, args.window, args.threshold) < 1 or args.eps < 0:
        parser.error("count, window, and threshold must be positive; EPS must be nonnegative")
    algorithms = {"tumbling": tumbling, "sliding": sliding}
    if args.algorithm == "custom":
        if not args.custom_module:
            parser.error("--algorithm custom requires --custom-module")
        algorithms["custom"] = importlib.import_module(args.custom_module).build
    writer = csv.writer(sys.stdout)
    writer.writerow(["algorithm", "events", "window_s", "threshold", "target_eps", "wall_s", "events_per_s", "alerts",
                     "sampled_processing_p99_us", "latency_samples", "peak_process_rss_bytes"])
    update = algorithms[args.algorithm](args.window, args.threshold)
    duration, alerts, p99, samples = measure(args.archive, args.count, update, args.eps)
    writer.writerow([args.algorithm, args.count, args.window, args.threshold, args.eps, round(duration, 3),
                     round(args.count / duration), alerts, p99, samples, peak_rss_bytes()])


if __name__ == "__main__":
    main()
