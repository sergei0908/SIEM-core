"""Measure Kafka drain, end-to-end DNS ingestion, outage recovery, and Shipper scaling."""

import argparse
import csv
import os
import socket
import subprocess
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from bench_vector_lanl import build_batches, kafka_offsets, send_batches


LANL_DNS_COUNT = 40_821_591
COMPOSE = ["docker", "compose", "-f", "experiments/compose_lanl_kafka.yml", "-f", "experiments/compose_lanl_pipeline.yml",
           "--profile", "pipeline"]
TOPICS_TOOL = "/opt/kafka/bin/kafka-topics.sh"


class Stand:
    def __init__(self):
        run = uuid4().hex[:12]
        self.topic = f"lanl-full-{run}"
        self.table_name = f"events_{run}"
        self.table = f"dns_bench.{self.table_name}"
        self.env = dict(os.environ, BENCH_TOPIC=self.topic, BENCH_TABLE=self.table_name, BENCH_GROUP=f"shipper-{run}")

    def call(self, *args, capture=False):
        return subprocess.run([*COMPOSE, *args], env=self.env, stdout=subprocess.PIPE if capture else sys.stderr,
                              check=True, text=True).stdout

    def start(self, *services, scale=1):
        options = ["--scale", f"shipper={scale}"] if "shipper" in services else []
        self.call("up", "-d", "--wait", "--wait-timeout", "90", *options, *services)

    def sql(self, sql):
        return self.call("exec", "-T", "clickhouse", "clickhouse-client", "--user", "bench", "--password", "bench",
                         "--query", sql, capture=True).strip()

    def create_table(self):
        self.sql("CREATE DATABASE IF NOT EXISTS dns_bench")
        self.sql(f"""CREATE TABLE {self.table} (
            event_id UInt64, relative_seconds UInt32,
            source_host LowCardinality(String), destination_host LowCardinality(String),
            raw_event String, collected_ms UInt64, inserted_at DateTime64(3) MATERIALIZED now64(3)
        ) ENGINE = MergeTree ORDER BY event_id""")

    def change_topic(self, action):
        options = ["--partitions", "3", "--replication-factor", "1"] if action == "create" else []
        self.call("exec", "-T", "kafka", TOPICS_TOOL, "--bootstrap-server", "kafka:9092", f"--{action}",
                  "--topic", self.topic, *options)


def wait_port(port):
    end = time.monotonic() + 30
    while time.monotonic() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Vector did not listen on localhost:{port}")


def wait_delivery(stand, count, timeout, start):
    end = time.monotonic() + timeout
    points = []
    while True:
        rows = int(stand.sql(f"SELECT count() FROM {stand.table}"))
        elapsed = time.perf_counter() - start
        points.append((round(elapsed, 3), rows, max(count - rows, 0)))
        if time.monotonic() >= end:
            return elapsed, points
        if rows >= count:
            unique = int(stand.sql(f"SELECT groupBitmapIf(event_id, event_id BETWEEN 1 AND {count}) FROM {stand.table}"))
            if unique == count:
                return elapsed, points
        time.sleep(2)


def save_timeline(stand, path):
    result = stand.sql(f"""
        SELECT second, sum(accepted), sum(written) FROM (
            SELECT intDiv(collected_ms, 1000) AS second, count() AS accepted, 0 AS written FROM {stand.table} GROUP BY second
            UNION ALL
            SELECT toUInt64(toUnixTimestamp(inserted_at)) AS second, 0 AS accepted, count() AS written FROM {stand.table} GROUP BY second
        ) GROUP BY second ORDER BY second
    """)
    bins = {int(second): (int(accepted), int(written))
            for second, accepted, written in (line.split() for line in result.splitlines())}
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["unix_second", "relative_second", "ingress_of_delivered", "written", "inflight_of_delivered"])
        if bins:
            first = min(bins)
            pending = 0
            for second in range(first, max(bins) + 1):
                accepted, written = bins.get(second, (0, 0))
                pending += accepted - written
                writer.writerow([second, second - first, accepted, written, pending])


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(columns)
        writer.writerows(rows)


def measure(stand, args, spool, batches):
    uses_kafka = args.kind not in ("direct", "outage-direct")
    backlog = args.kind in ("drain", "scale")
    port = 18082 if uses_kafka else 18083
    stand.call("stop", "vector", "shipper", "direct", "clickhouse", "kafka")
    stand.start(*(("clickhouse", "kafka") if uses_kafka else ("clickhouse",)))
    stand.create_table()
    if uses_kafka:
        stand.change_topic("create")
    if backlog:
        stand.start("vector")
        wait_port(port)
        prefill_seconds, _ = send_batches("127.0.0.1", port, spool, batches, args.workers, warmup=False)
        if sum(kafka_offsets(stand.topic, COMPOSE).values()) != args.count:
            raise RuntimeError("The Kafka topic does not contain the expected number of events")
        stand.call("stop", "vector")
        start = time.perf_counter()
        stand.start("shipper", scale=args.shippers)
        ack_seconds, http_latencies, outage_start, outage_end = 0, [], 0, 0
    else:
        if uses_kafka:
            stand.start("shipper", "vector")
        else:
            stand.start("direct")
        wait_port(port)
        start = time.perf_counter()
        prefill_seconds, outage_start, outage_end = 0, 0, 0
        if args.kind.startswith("outage-"):
            with ThreadPoolExecutor(max_workers=1) as pool:
                replay = pool.submit(send_batches, "127.0.0.1", port, spool, batches, args.workers, args.eps, False)
                time.sleep(args.outage_after)
                if replay.done():
                    replay.result()
                    raise RuntimeError("Replay finished before the outage could be injected")
                stand.call("pause", "clickhouse")
                outage_start = time.time_ns() // 1_000_000
                try:
                    time.sleep(args.outage_seconds)
                finally:
                    stand.call("unpause", "clickhouse")
                    outage_end = time.time_ns() // 1_000_000
                ack_seconds, http_latencies = replay.result()
        else:
            ack_seconds, http_latencies = send_batches("127.0.0.1", port, spool, batches, args.workers, args.eps, False)
    complete_seconds, points = wait_delivery(stand, args.count, args.timeout, start)
    return uses_kafka, backlog, prefill_seconds, ack_seconds, http_latencies, outage_start, outage_end, complete_seconds, points


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--kind", choices=("drain", "kafka", "direct", "outage-kafka", "outage-direct", "scale"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--count", type=int, default=LANL_DNS_COUNT)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--batch-size", type=int, default=2000)
    parser.add_argument("--shippers", type=int, choices=(1, 2, 3), default=1)
    parser.add_argument("--eps", type=int, default=100_000)
    parser.add_argument("--timeout", type=int, default=900, help="maximum seconds to wait after replay")
    parser.add_argument("--outage-after", type=int, default=30)
    parser.add_argument("--outage-seconds", type=int, default=15)
    args = parser.parse_args()
    if min(args.count, args.workers, args.batch_size, args.timeout, args.outage_seconds) < 1 or args.eps < 0 or args.outage_after < 0:
        parser.error("count, workers, batch size, timeout and outage duration must be positive; EPS and outage delay must be nonnegative")
    if args.kind.startswith("outage-") and (args.eps == 0 or args.count / args.eps <= args.outage_after + args.outage_seconds):
        parser.error("outage runs need a rate limit and must continue beyond the outage")
    args.output.parent.mkdir(exist_ok=True, parents=True)
    stand = Stand()
    print(f"Run table: {stand.table}; Kafka topic (if used): {stand.topic}", file=sys.stderr, flush=True)
    try:
        with TemporaryDirectory() as temp_dir:
            spool = Path(temp_dir) / "events.ndjson"
            batches = build_batches(args.archive, spool, args.count, args.batch_size)
            args.workers = min(args.workers, len(batches))
            (uses_kafka, backlog, prefill, ack, http_latencies, outage_start, outage_end, total, points) = measure(stand, args, spool, batches)

        rows, unique, expected_ids, p50, p95, p99, last_insert = stand.sql(f"""
            SELECT count(), groupBitmap(event_id), groupBitmapIf(event_id, event_id BETWEEN 1 AND {args.count}),
              quantileTDigest(0.50)(toUnixTimestamp64Milli(inserted_at) - toInt64(collected_ms)),
              quantileTDigest(0.95)(toUnixTimestamp64Milli(inserted_at) - toInt64(collected_ms)),
              quantileTDigest(0.99)(toUnixTimestamp64Milli(inserted_at) - toInt64(collected_ms)),
              max(toUnixTimestamp64Milli(inserted_at)) FROM {stand.table}
        """).split()
        rows, unique, expected_ids, last_insert = map(int, (rows, unique, expected_ids, last_insert))
        valid = rows == expected_ids == args.count
        kafka_count = sum(kafka_offsets(stand.topic, COMPOSE).values()) if uses_kafka else ""
        http_p99 = http_latencies[(99 * len(http_latencies) + 99) // 100 - 1] if http_latencies else ""
        recovery = max(last_insert - outage_end, 0) / 1000 if outage_end and valid else ""
        write_csv(args.output, ["kind", "table", "topic", "shippers", "target_eps", "expected", "kafka_records",
                                "rows", "unique_ids", "missing_ids", "duplicates", "complete", "prefill_s", "http_ack_s", "http_eps",
                                "http_batch_p99_ms", "completion_s", "effective_written_eps", "pipeline_p50_ms", "pipeline_p95_ms",
                                "pipeline_p99_ms", "outage_start_ms", "outage_end_ms", "post_outage_to_last_write_s"],
                  [[args.kind, stand.table, stand.topic if uses_kafka else "", args.shippers if uses_kafka else 0,
                    0 if backlog else args.eps, args.count, kafka_count, rows, unique, args.count - expected_ids, rows - unique, valid,
                    round(prefill, 3), round(ack, 3), round(args.count / ack) if ack else "", http_p99,
                    round(total, 3), round(rows / total), p50, p95, p99, outage_start, outage_end, recovery]])
        write_csv(args.output.with_suffix(".drain.csv"), ["elapsed_s", "rows_written", "rows_remaining"], points)
        save_timeline(stand, args.output.with_suffix(".timeline.csv"))
        print(args.output)
        if not valid or (uses_kafka and kafka_count != args.count):
            raise RuntimeError("Delivery count or ID range mismatched; see CSV and retained benchmark data")
        stand.call("stop", "vector", "shipper", "direct")
        if uses_kafka:
            stand.change_topic("delete")
        stand.sql(f"DROP TABLE {stand.table} SYNC")
    finally:
        stand.call("stop", "vector", "shipper", "direct", "clickhouse", "kafka")


if __name__ == "__main__":
    main()
