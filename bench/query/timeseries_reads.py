#!/usr/bin/env python3
import argparse
import hashlib
from itertools import chain, islice
import json
from pathlib import Path
import tempfile
import time

from multimodal_join import server, values
from read_paths import percentile, query


CASES = ("latest_by_tag", "time_window", "bounded_tag", "time_bucket", "group_by_tag")
START_NS = 1_796_601_600_000_000_000


def timestamp(index):
    return START_NS + index * 1_000_000_000


def tags(host):
    return {"host": f"h{host}", "region": f"r{host % 4}"}


def seed(client, args):
    query(client, "SET CONFIG runtime.result_cache.enabled = false")
    query(client, "SET CONFIG storage.auto_checkpoint_pages = 0")
    query(client, "CREATE TIMESERIES readings")
    indices = iter(range(args.points))
    if args.late:
        indices = chain((i for i in range(args.points) if i % 17), range(0, args.points, 17))
    elapsed = 0
    while batch := list(islice(indices, args.batch_size)):
        rows = [
            f"('cpu',{i + 0.25},{json.dumps(tags(i % args.hosts))},{timestamp(i)})"
            for i in batch
        ]
        sql = "INSERT INTO readings (metric,value,tags,timestamp) VALUES " + ",".join(rows)
        start = time.perf_counter_ns()
        response = query(client, sql)
        elapsed += time.perf_counter_ns() - start
        if response.get("affected_rows") != len(batch):
            raise RuntimeError(f"incomplete batch starting at point {batch[0]}")
    start = time.perf_counter_ns()
    if client.request("POST", "/checkpoint").get("ok") is not True:
        raise RuntimeError("checkpoint failed")
    return {
        "insert_request_ms": elapsed / 1e6,
        "points_per_second": args.points * 1e9 / elapsed,
        "checkpoint_ms": (time.perf_counter_ns() - start) / 1e6,
    }


def workload(name, count, hosts, trial):
    if name == "group_by_tag":
        sql = "SELECT tags.host AS host, COUNT(*) AS n FROM readings GROUP BY tags.host"
        expected = [
            {"host": f"h{h}", "n": len(range(h, count, hosts))}
            for h in range(hosts)
        ]
        return sql, sorted(expected, key=lambda row: row["host"])
    if name == "time_bucket":
        sql = ("SELECT time_bucket(1m) AS t, AVG(value) AS v, COUNT(*) AS n "
               "FROM readings GROUP BY time_bucket(1m) ORDER BY t")
        expected = []
        for i in range(0, count, 60):
            size = min(60, count - i)
            expected.append({
                "t": {"$uint": str(timestamp(i))},
                "v": i + (size - 1) / 2 + 0.25,
                "n": size,
            })
        return sql, expected

    predicates = []
    end = count
    width = min(count, 256)
    if name != "latest_by_tag":
        end -= trial * 37 % (count - width + 1)
        predicates.append(f"timestamp >= {timestamp(end - width)} AND timestamp < {timestamp(end)}")
    latest = end - 1
    if name != "time_window":
        host = trial % hosts if name == "latest_by_tag" else (latest - trial % width) % hosts
        predicates.append(f"tags.host = 'h{host}'")
        latest -= (latest - host) % hosts
    sql = ("SELECT timestamp,value,tags FROM readings WHERE " + " AND ".join(predicates)
           + " ORDER BY timestamp DESC LIMIT 1")
    expected = [{
        "timestamp": {"$uint": str(timestamp(latest))},
        "value": latest + 0.25,
        "tags": tags(latest % hosts),
    }]
    return sql, expected


def measure(client, args):
    if values(client, "SHOW CONFIG runtime.result_cache.enabled")[0]["value"] is not False:
        raise RuntimeError("result cache must be disabled")
    if values(client, "SELECT COUNT(*) AS n FROM readings") != [{"n": args.points}]:
        raise RuntimeError("wrong point count after reopen")
    results = {}
    for name in args.cases:
        samples = []
        for trial in range(args.rounds + 1):
            sql, expected = workload(name, args.points, args.hosts, trial)
            start = time.perf_counter_ns()
            response = query(client, sql)
            elapsed = (time.perf_counter_ns() - start) / 1e6
            rows = [record["values"] for record in response["result"]["records"]]
            if name == "group_by_tag":
                rows.sort(key=lambda row: str(row.get("host")))
            if rows != expected:
                raise RuntimeError(f"{name}: expected {len(expected)} rows like {expected[:2]}, "
                                   f"got {len(rows)} like {rows[:2]} for {sql}")
            if trial == 0:
                example = sql
            else:
                samples.append(elapsed)
        plan = values(client, "EXPLAIN ANALYZE " + example)
        pages = plan[0].get("logical_page_reads")
        if type(pages) is not int or pages < 0:
            raise RuntimeError(f"missing logical page reads for {name}")
        results[name] = {
            "example": example,
            "example_logical_page_reads": pages,
            "p50_ms": percentile(samples, 0.50),
            "p95_ms": percentile(samples, 0.95),
            "samples_ms": samples,
        }
    return results


def main():
    parser = argparse.ArgumentParser(
        description="Check time-series ingestion and warm reads after reopening a paged database. "
                    "Request times include loopback HTTP and JSON decoding."
    )
    parser.add_argument("--binary", type=Path, required=True, help="RedDB server executable")
    parser.add_argument("--points", type=int, default=8192)
    parser.add_argument("--hosts", type=int, default=64, help="Distinct series")
    parser.add_argument("--batch-size", type=int, default=128)
    parser.add_argument("--late", action="store_true", help="Defer every 17th sample to the end")
    parser.add_argument("--rounds", type=int, default=25, help="Timed reads after one warmup per case")
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    args = parser.parse_args()
    if not (64 <= args.points <= 100_000_000 and 1 <= args.hosts <= args.points):
        parser.error("expected 64..100000000 points and 1..points hosts")
    if not (1 <= args.batch_size <= 1024 and 1 <= args.rounds <= 1000):
        parser.error("expected batch size 1..1024 and 1..1000 rounds")

    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256()
    with binary.open("rb") as executable:
        for chunk in iter(lambda: executable.read(1024 * 1024), b""):
            digest.update(chunk)
    report = {
        "binary_sha256": digest.hexdigest(),
        "points": args.points,
        "hosts": args.hosts,
        "batch_size": args.batch_size,
        "late": args.late,
        "rounds": args.rounds,
    }
    with tempfile.TemporaryDirectory(prefix="reddb-timeseries-") as temp:
        directory = Path(temp)
        with server(binary, directory, "initial") as (client, _):
            report["ingest"] = seed(client, args)
        files = {p.name: p.stat().st_size for p in directory.glob("*.rdb*") if p.is_file()}
        if not any(name.endswith(".rdb") and size for name, size in files.items()):
            raise RuntimeError("no database file after checkpoint")
        report["checkpoint_files"] = files
        report["checkpoint_bytes_per_point"] = sum(files.values()) / args.points
        with server(binary, directory, "reopened") as (client, _):
            report["reopened"] = measure(client, args)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
