"""Replay prebuilt LANL DNS batches from disk with bounded memory."""

import argparse
import csv
import gzip
import json
import math
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier


def build_batches(path, output, count, batch_size):
    batches = []
    written = 0
    next_report = 5_000_000
    with gzip.open(path, "rt", encoding="utf-8") as source, output.open("wb") as spool:
        while written < count:
            lines = list(islice(source, min(batch_size, count - written)))
            if not lines:
                raise ValueError(f"Requested {count} events, archive contains only {written}")
            body = "\n".join(json.dumps({"event_id": index, "raw_event": line.rstrip("\r\n")},
                                        separators=(",", ":"))
                             for index, line in enumerate(lines, written + 1))
            data = body.encode("utf-8")
            batches.append((spool.tell(), len(data), written))
            spool.write(data)
            written += len(lines)
            if written >= next_report:
                print(f"Prepared {written:,}/{count:,} replay events", file=sys.stderr, flush=True)
                next_report += 5_000_000
    return batches


def send_batch(connection, body):
    start = time.perf_counter()
    connection.request("POST", "/", body, {"Content-Type": "application/x-ndjson"})
    response = connection.getresponse()
    response_body = response.read()
    if not 200 <= response.status < 300:
        raise RuntimeError(f"HTTP {response.status}: {response_body[:200]!r}")
    return (time.perf_counter() - start) * 1000


def send_batches(host, port, spool, batches, workers, target_eps=0, warmup=True):
    # Warm one connection per worker and start its measured batches together.
    start = 0.0

    def mark_started():
        nonlocal start
        start = time.perf_counter()

    ready = Barrier(workers + 1, action=mark_started, timeout=30)

    def worker(assigned):
        connection = HTTPConnection(host, port, timeout=30)
        try:
            if warmup:
                send_batch(connection, b'{"event_id":0,"raw_event":"1,C1,C2"}')
            else:
                connection.connect()
            latency = []
            with spool.open("rb") as payload:
                ready.wait()
                for position, size, preceding in assigned:
                    payload.seek(position)
                    body = payload.read(size)
                    if len(body) != size:
                        raise IOError("Incomplete batch in replay file")
                    if target_eps:
                        delay = start + preceding / target_eps - time.perf_counter()
                        if delay > 0:
                            time.sleep(delay)
                    latency.append(send_batch(connection, body))
            return latency
        except Exception:
            ready.abort()
            raise
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(worker, batches[index::workers]) for index in range(workers)]
        try:
            ready.wait()
        except Exception:
            for future in futures:
                future.result()
            raise
        latencies = sorted(latency for future in futures for latency in future.result())
    return time.perf_counter() - start, latencies


def kafka_offsets(topic="lanl-dns-bench", compose=None):
    compose = compose or ["docker", "compose", "-f", "experiments/compose_lanl_kafka.yml"]
    output = subprocess.check_output([
        *compose, "exec", "-T", "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092",
        "--topic", topic, "--time", "-1",
    ], text=True)
    offsets = {}
    for line in output.splitlines():
        name, partition, offset = line.split(":")
        if name == topic:
            offsets[int(partition)] = int(offset)
    if set(offsets) != {0, 1, 2}:
        raise RuntimeError(f"Expected offsets for three Kafka partitions, received {offsets}")
    return offsets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--count", type=int, default=1_000_000)
    parser.add_argument("--batch-size", type=int, default=2000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--start", choices=("raw", "normalized"), default="raw")
    parser.add_argument("--mode", choices=("both", "kafka"), default="both")
    parser.add_argument("--eps", type=int, default=0, help="target EPS, zero sends without a rate limit")
    args = parser.parse_args()
    if min(args.count, args.batch_size, args.workers) < 1:
        parser.error("count, batch size, and workers must be positive")
    if args.eps < 0:
        parser.error("--eps must be zero or positive")
    with TemporaryDirectory() as temp_dir:
        spool = Path(temp_dir) / "events.ndjson"
        batches = build_batches(args.archive, spool, args.count, args.batch_size)
        measure(args, spool, batches)


def measure(args, spool, batches):
    workers = min(args.workers, len(batches))
    ports = {"kafka": 18082} if args.mode == "kafka" else {"raw": 18080, "normalized": 18081}
    modes = sorted(ports, key=lambda mode: mode != args.start)
    writer = csv.writer(sys.stdout)
    header = ["mode", "events_acknowledged", "batch_size", "workers", "seconds", "eps", "http_p95_ms", "http_p99_ms", "target_eps"]
    if args.mode == "kafka":
        header += ["kafka_warmup_events", *[f"kafka_partition_{i}_with_warmup" for i in range(3)]]
    writer.writerow(header)
    for mode in modes:
        before = kafka_offsets() if mode == "kafka" else None
        seconds, latencies = send_batches("127.0.0.1", ports[mode], spool, batches, workers, args.eps)
        p95 = latencies[math.ceil(0.95 * len(latencies)) - 1]
        p99 = latencies[math.ceil(0.99 * len(latencies)) - 1]
        row = [mode, args.count, args.batch_size, workers, round(seconds, 4),
               round(args.count / seconds), round(p95, 2), round(p99, 2), args.eps]
        if before is not None:
            after = kafka_offsets()
            counts = [after[i] - before[i] for i in range(3)]
            if sum(counts) != args.count + workers:
                raise RuntimeError(f"Kafka offsets increased by {counts}; expected {args.count} events and {workers} warmups")
            row.extend([workers, *counts])
        writer.writerow(row)


if __name__ == "__main__":
    main()
