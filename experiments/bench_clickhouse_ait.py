"""Compare three MergeTree schemas on the same prefix of AIT-ADS or LANL DNS."""

import argparse
import csv
import gzip
import json
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path, PurePosixPath
from statistics import median
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZipFile


SCHEMAS = {
    "ait-ads": {
        "raw": ("raw_event String", "JSONExtractInt(raw_event, 'rule', 'level') >= 5"),
        "normalized": ("level Int64", "level >= 5"),
        "hybrid": ("level Int64, raw_event String", "level >= 5"),
    },
    "lanl-dns": {
        "raw": ("raw_event String", "splitByChar(',', raw_event)[3] != '?'"),
        "normalized": ("destination_host LowCardinality(String)", "destination_host != '?'"),
        "hybrid": ("destination_host LowCardinality(String), raw_event String", "destination_host != '?'"),
    },
}


def archive_events(archive_path, dataset):
    if dataset == "lanl-dns":
        with gzip.open(archive_path, "rt", encoding="utf-8") as source:
            for line in source:
                raw = line.rstrip("\r\n")
                timestamp, host, destination = raw.split(",")
                if not timestamp.isdecimal():
                    raise ValueError(f"Invalid LANL DNS timestamp: {timestamp!r}")
                yield host, raw, {"destination_host": destination}
        return

    with ZipFile(archive_path) as archive:
        for member in sorted(archive.namelist()):
            name = PurePosixPath(member).name
            if not name.endswith(("_wazuh.json", "_aminer.json")):
                continue
            scenario = name.rsplit("_", 1)[0]
            with archive.open(member) as source:
                for line in source:
                    if not line.strip():
                        continue
                    raw = line.decode("utf-8").rstrip("\r\n")
                    rule = json.loads(raw).get("rule")
                    level = rule.get("level") if isinstance(rule, dict) else None
                    yield scenario, raw, {"level": level if type(level) is int else 0}


def prepare_inputs(archive_path, files, count, dataset):
    with ExitStack() as stack:
        events = archive_events(archive_path, dataset)
        stack.callback(events.close)
        outputs = {
            variant: stack.enter_context(path.open("w", encoding="utf-8", newline="\n"))
            for variant, path in files.items()
        }
        written = 0
        for event_id, (group, raw_event, normalized) in enumerate(islice(events, count), 1):
            common = {"event_id": event_id, "event_group": group}
            rows = {
                "raw": dict(common, raw_event=raw_event),
                "normalized": dict(common, **normalized),
                "hybrid": dict(common, raw_event=raw_event, **normalized),
            }
            for variant, row in rows.items():
                outputs[variant].write(json.dumps(row, ensure_ascii=False) + "\n")
            written += 1
            if written % 5_000_000 == 0:
                print(f"Prepared {written:,}/{count:,} input rows", file=sys.stderr, flush=True)
    if written != count:
        raise ValueError(f"Requested {count} alerts, found {written} in {archive_path}")


def query(container, sql, stdin=None, settings=()):
    command = ["docker", "exec", "-i", container, "clickhouse-client", *settings, "--query", sql]
    return subprocess.run(command, stdin=stdin, check=True, stdout=subprocess.PIPE, text=True).stdout.strip()


def measure(container, database, dataset, variant, path, count, batch_size):
    columns, predicate = SCHEMAS[dataset][variant]
    table = f"{database}.{variant}"
    query(container, f"CREATE TABLE {table} (event_id UInt64, event_group LowCardinality(String), "
                     f"{columns}) ENGINE = MergeTree ORDER BY (event_group, event_id)")
    with path.open("rb") as source:
        start = time.perf_counter()
        query(container, f"INSERT INTO {table} FORMAT JSONEachRow", source, settings=(
            f"--max_insert_block_size={batch_size}", "--input_format_parallel_parsing=0",
        ))
        seconds = time.perf_counter() - start
    rows, unique_ids, first_id, last_id = map(int, query(container, f"""
        SELECT count(), groupBitmap(event_id), min(event_id), max(event_id) FROM {table}
    """).split())
    if (rows, unique_ids, first_id, last_id) != (count, count, 1, count):
        raise RuntimeError(f"{table}: expected {count} rows and IDs, got {rows} rows and {unique_ids} IDs")

    # Measure storage after compaction, outside the insertion timer.
    query(container, f"OPTIMIZE TABLE {table} FINAL")
    disk, compressed, uncompressed = map(int, query(container, f"""
        SELECT sum(bytes_on_disk), sum(data_compressed_bytes), sum(data_uncompressed_bytes)
        FROM system.parts WHERE active AND database = '{database}' AND table = '{variant}'
    """).split())
    select = f"SELECT event_group, countIf({predicate}) FROM {table} GROUP BY event_group ORDER BY event_group"
    expected = query(container, select)
    elapsed = []
    for _ in range(3):
        start = time.perf_counter()
        if query(container, select) != expected:
            raise RuntimeError(f"Query results changed for {table}")
        elapsed.append(time.perf_counter() - start)
    return {
        "database": database, "dataset": dataset, "schema": variant, "rows": rows, "batch_setting": batch_size,
        "insert_seconds": round(seconds, 4), "insert_eps": round(rows / seconds),
        "bytes_on_disk": disk, "bytes_per_alert": round(disk / rows, 2),
        "compression_ratio": round(uncompressed / compressed, 2),
        "query_median_wall_ms": round(1000 * median(elapsed), 1),
    }, expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--dataset", choices=SCHEMAS, default="ait-ads")
    parser.add_argument("--container", default="siem-ch-bench")
    parser.add_argument("--count", type=int, default=1_000_000)
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument("--start-schema", choices=("raw", "normalized", "hybrid"), default="raw")
    args = parser.parse_args()
    if args.count < 1 or args.batch_size < 1:
        parser.error("--count and --batch-size must be positive")
    print(f"ClickHouse {query(args.container, 'SELECT version()')}", file=sys.stderr)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    database = f"siem_bench_{stamp}_{uuid4().hex[:8]}"
    variants = list(SCHEMAS[args.dataset])
    first = variants.index(args.start_schema)
    variants = variants[first:] + variants[:first]
    with TemporaryDirectory() as temp_dir:
        files = {variant: Path(temp_dir) / f"{variant}.jsonl" for variant in variants}
        prepare_inputs(args.archive, files, args.count, args.dataset)
        query(args.container, f"CREATE DATABASE {database}")
        results, query_results = zip(*(
            measure(args.container, database, args.dataset, variant, path, args.count, args.batch_size)
            for variant, path in files.items()
        ))
    if len(set(query_results)) != 1:
        raise RuntimeError("The three schemas returned different results for the same query")
    writer = csv.DictWriter(sys.stdout, fieldnames=list(results[0]))
    writer.writeheader()
    writer.writerows(results)


if __name__ == "__main__":
    main()
