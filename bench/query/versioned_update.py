#!/usr/bin/env python3
"""Checked versioned UPDATE benchmark over loopback HTTP with durable storage."""

import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import os
import platform
import random
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kv"))
from compare import ProtocolError, RedClient, percentile

TABLE = "update_bench"
COLUMNS = "id,k1,k2,k3,k4,payload"
MEMORY_BUDGET = "1GiB"
CHECKPOINT_HANDLER_TIMEOUT_MS = 120_000
REPORT = "versioned_update.json"
PROBE_PREFIX = "versioned_update_probe "


def query(client, sql):
    return client.request("POST", "/query", {"query": sql})


def values(client, sql):
    return [record["values"] for record in query(client, sql)["result"]["records"]]


def checked_write(client, sql, expected):
    result = query(client, sql)
    if result.get("affected_rows") != expected:
        raise ProtocolError(f"expected {expected} affected rows for {sql[:120]}: {result}")


def first_row_rid(client):
    rows = query(client, f"SELECT id FROM {TABLE} WHERE id = 0")["result"]["records"]
    if len(rows) != 1 or rows[0]["values"] != {"id": 0}:
        raise AssertionError(f"expected exactly one visible row with id 0: {rows}")
    return rows[0]["meta"]["rid"]


def connect(port):
    client = RedClient("127.0.0.1", port, TABLE)
    client.connection.sock.settimeout(300)
    client.connection.timeout = 300
    return client


@contextlib.contextmanager
def server(binary, folder, log_path, handler_timeout_ms=30_000):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = {
        **os.environ,
        "REDDB_DURABILITY": "sync",
        "REDDB_DURABILITY_MODE": "sync",
        "REDDB_MEMORY_BUDGET": MEMORY_BUDGET,
        "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false",
        "RUST_LOG": "warn",
    }
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "server", "--bind", f"127.0.0.1:{port}",
             "--path", str(folder / "data.rdb"), "--storage-preset", "embedded",
             "--bounded-disk-residency", "--http-handler-timeout-ms", str(handler_timeout_ms),
             "--no-log-file"],
            cwd=folder, stdout=log, stderr=subprocess.STDOUT, env=env,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    client = connect(port)
                except OSError:
                    time.sleep(0.1)
                    continue
                try:
                    live = client.request("GET", "/health/live")
                except (OSError, ProtocolError):
                    client.close()
                    time.sleep(0.1)
                    continue
                if live.get("phase") == "ready":
                    break
                client.close()
                time.sleep(0.1)
            else:
                raise RuntimeError(f"server failed to become ready; see {log_path}")
            try:
                if client.request("GET", "/stats").get("paged_mode") is not True:
                    raise RuntimeError(f"{log_path}: the server is not using paged storage")
                yield client, port, psutil.Process(process.pid)
            finally:
                client.close()
        finally:
            # Measured writes use forced exit before the harness requests a checkpoint.
            if process.poll() is None:
                process.kill()
            process.wait(timeout=30)


def expected_row(row_id, count, updated, changed):
    return {
        "id": row_id,
        "k1": row_id + (count if changed and row_id < updated else 0),
        "k2": row_id * 3,
        "k3": -row_id,
        "k4": row_id * 7,
        "payload": int(not changed and row_id < updated),
    }


def verify(client, count, updated, changed, indexes):
    actual = values(client, f"SELECT {COLUMNS} FROM {TABLE} ORDER BY id")
    if len(actual) != count:
        raise AssertionError(f"row count {len(actual)}; expected {count}")
    for row_id, row in enumerate(actual):
        expected = expected_row(row_id, count, updated, changed)
        if row != expected:
            raise AssertionError(f"row {row_id} mismatch: expected {expected}, got {row}")
    if indexes:
        last = min(updated, 4)
        offset = count if changed else 0
        expected = [expected_row(i, count, updated, changed) for i in range(last)]
        if values(client, f"SELECT {COLUMNS} FROM {TABLE} WHERE k1 = {offset}") != expected[:1]:
            raise AssertionError("secondary index equality mismatch")
        actual = values(
            client, f"SELECT {COLUMNS} FROM {TABLE} WHERE k1 >= {offset} AND k1 < {offset + last} ORDER BY k1"
        )
        if actual != expected:
            raise AssertionError("secondary index range mismatch")
        if changed and values(client, f"SELECT id FROM {TABLE} WHERE k1 = 0"):
            raise AssertionError("retired secondary key is still visible")


def seed(binary, folder, log, count):
    folder.mkdir()
    with server(binary, folder, log) as (client, _, _):
        query(client, f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, k1 INTEGER, k2 INTEGER,"
                      "k3 INTEGER, k4 INTEGER, payload INTEGER)")
        for first in range(0, count, 512):
            last = min(first + 512, count)
            rows = ",".join(f"({i},{i},{i * 3},{-i},{i * 7},0)" for i in range(first, last))
            checked_write(client, f"INSERT INTO {TABLE} ({COLUMNS}) VALUES {rows}", last - first)
        verify(client, count, 0, False, 0)
        client.request("POST", "/checkpoint")


def add_indexes(binary, folder, log, base, indexes):
    shutil.copytree(base, folder)
    with server(binary, folder, log) as (client, _, _):
        for index in range(1, indexes + 1):
            query(client, f"CREATE INDEX update_k{index} ON {TABLE} (k{index}) USING BTREE")
        client.request("POST", "/checkpoint")


def read_continuously(port, count, stop, ready):
    client = connect(port)
    try:
        completed = 0
        # This row is outside the writer's range.
        expected = [{"id": count - 1, "payload": 0}]
        while not stop.is_set():
            actual = values(client, f"SELECT id,payload FROM {TABLE} WHERE k1 = {count - 1}")
            if actual != expected:
                raise AssertionError(f"concurrent read mismatch: {actual}")
            completed += 1
            ready.set()
        return completed
    finally:
        client.close()


def process_peak(process, stop):
    peak = process.memory_info().rss
    while not stop.wait(0.02):
        peak = max(peak, process.memory_info().rss)
    return peak


def measure(client, port, process, count, updated, batch, changed, reader, indexed_target):
    assignment = f"k1 = k1 + {count}" if changed else "payload = payload + 1"
    target, factor = ("k2", 3) if indexed_target else ("id", 1)
    statements = [
        (f"UPDATE {TABLE} SET {assignment} WHERE {target} >= {factor * i} "
         f"AND {target} < {factor * min(i + batch, updated)}",
         min(batch, updated - i))
        for i in range(0, updated, batch)
    ]
    samples = []
    stop_reader, ready = threading.Event(), threading.Event()
    stop_peak = threading.Event()
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        reading = pool.submit(read_continuously, port, count, stop_reader, ready) if reader else None
        try:
            if reading is not None and not ready.wait(30):
                if reading.done():
                    reading.result()
                raise RuntimeError("concurrent reader did not become ready")
            before_rss = process.memory_info().rss
            before_cpu = process.cpu_times()
            before_io = process.io_counters()
            sample_task = pool.submit(process_peak, process, stop_peak)
            start = time.perf_counter_ns()
            for sql, affected in statements:
                statement_start = time.perf_counter_ns()
                checked_write(client, sql, affected)
                samples.append(time.perf_counter_ns() - statement_start)
            wall_ns = time.perf_counter_ns() - start
            after_cpu = process.cpu_times()
            after_io = process.io_counters()
            after_rss = process.memory_info().rss
        finally:
            stop_reader.set()
            stop_peak.set()
        peak = max(before_rss, after_rss, sample_task.result())
        reads = reading.result() if reading is not None else 0
    milliseconds = [elapsed / 1_000_000 for elapsed in samples]
    return {
        "update_rows": updated, "statement_ns": samples,
        "p50_ms": statistics.median(milliseconds), "p95_ms": percentile(milliseconds, 0.95),
        "p99_ms": percentile(milliseconds, 0.99), "wall_ns": wall_ns,
        "rows_per_second": updated * 1_000_000_000 / wall_ns,
        "server_cpu_seconds": after_cpu.user - before_cpu.user + after_cpu.system - before_cpu.system,
        "server_sampled_peak_rss_bytes": peak,
        "server_write_bytes": after_io.write_bytes - before_io.write_bytes,
        "reader_verified_queries": reads,
    }


def read_probe(path, statements):
    entries = [
        json.loads(line.split(PROBE_PREFIX, 1)[1])
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines()
        if PROBE_PREFIX in line
    ]
    if not entries:
        return None
    if len(entries) != statements:
        raise RuntimeError(f"{path}: expected {statements} probe summaries, found {len(entries)}")
    return {field: sum(entry[field] for entry in entries) for field in entries[0]}


def run_case(binary, fixture, log, recovery_log, args, indexes, profile, changed, reader):
    batch = args.updated if profile == "bulk" else args.batch
    # Copy the entire stopped data directory so sidecars and the persisted
    # index topology are identical for the reference and candidate.
    folder = log.with_suffix("")
    shutil.copytree(fixture, folder)
    try:
        with server(binary, folder, log) as (client, port, process):
            rid = first_row_rid(client)
            record = measure(
                client, port, process, args.rows, args.updated, batch, changed, reader, args.indexed_target
            )
            if first_row_rid(client) != rid:
                raise AssertionError("UPDATE changed the logical identity of row 0")
            verify(client, args.rows, args.updated, changed, indexes)
        with server(binary, folder, recovery_log, CHECKPOINT_HANDLER_TIMEOUT_MS) as (client, _, _):
            verify(client, args.rows, args.updated, changed, indexes)
            client.request("POST", "/checkpoint")
        with server(binary, folder, recovery_log.with_suffix(".checkpoint.log")) as (client, _, _):
            verify(client, args.rows, args.updated, changed, indexes)
        probe = read_probe(log, len(record["statement_ns"]))
        if probe is not None:
            if probe["wal_bytes"] <= 0 or probe["total_ns"] <= 0:
                raise RuntimeError(f"{log}: UPDATE probe missed durable WAL or statement time")
            record["profile"] = probe
        record["verified"] = "live, after process kill, and after checkpoint/reopen"
        return record
    finally:
        shutil.rmtree(folder)


def cases(main_only):
    if main_only:
        return [(4, "batch", False, False)]
    return [
        (indexes, profile, changed, False)
        for profile in ("batch", "bulk")
        for indexes in (0, 1, 4)
        for changed in (False, True)
        if indexes or not changed
    ] + [(4, profile, False, True) for profile in ("batch", "bulk")]


def ratio_interval(ratios):
    randomizer = random.Random(74)
    medians = sorted(statistics.median(randomizer.choices(ratios, k=len(ratios))) for _ in range(10000))
    return {"median": statistics.median(ratios), "bootstrap_95": [medians[250], medians[9749]]}


def summarize(runs, paired):
    summary = {}
    for case, _, _, _ in runs:
        if case in summary:
            continue
        metrics = ("p50_ms", "p95_ms", "p99_ms", "rows_per_second", "server_cpu_seconds",
                   "server_sampled_peak_rss_bytes", "server_write_bytes")
        reference = {index: record for key, label, index, record in runs if key == case and label == "baseline"}
        summary[case] = {
            "baseline": {metric: statistics.median(row[metric] for row in reference.values()) for metric in metrics}
        }
        if paired:
            candidate = {index: record for key, label, index, record in runs if key == case and label == "candidate"}
            summary[case]["candidate"] = {
                metric: statistics.median(row[metric] for row in candidate.values()) for metric in metrics
            }
            summary[case]["candidate_to_baseline"] = {
                metric: ratio_interval([candidate[i][metric] / reference[i][metric] for i in reference])
                for metric in metrics if all(row[metric] > 0 for row in reference.values())
            }
    return summary


def engine(binary, revision):
    return {
        "revision": revision, "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "version": subprocess.check_output([str(binary), "--version"], text=True).strip(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--baseline-revision", required=True)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--candidate-revision")
    parser.add_argument("--seed-with", type=Path, help="create fixtures with an older release for compatibility")
    parser.add_argument("--fixtures-from", type=Path, help="reuse stopped fixtures from a previous run")
    parser.add_argument("--out", type=Path, required=True, help="new output directory")
    parser.add_argument("--rounds", type=int, default=9)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--updated", type=int, default=8192)
    parser.add_argument("--batch", type=int, default=64)
    parser.add_argument("--main-only", action="store_true")
    parser.add_argument("--indexed-target", action="store_true", help="select the same rows via k2's B-tree")
    args = parser.parse_args()
    if not (args.rounds >= 1 and 0 < args.batch <= args.updated < args.rows):
        parser.error("require positive rounds and 0 < batch <= updated < rows")
    if bool(args.candidate) != bool(args.candidate_revision):
        parser.error("--candidate and --candidate-revision must be supplied together")
    if args.seed_with and args.fixtures_from:
        parser.error("--seed-with and --fixtures-from are mutually exclusive")
    if args.indexed_target and not args.main_only:
        parser.error("--indexed-target requires --main-only")
    args.out = args.out.resolve()
    args.baseline = args.baseline.resolve()
    candidate = args.candidate.resolve() if args.candidate else None
    seed_binary = args.seed_with.resolve() if args.seed_with else args.baseline
    args.out.mkdir(parents=True)
    report = {
        "status": "running", "host": platform.platform(), "logical_cpus": psutil.cpu_count(),
        "classification": "loopback HTTP, shared-host diagnostic, no competitive claim",
        "conditions": {"rows": args.rows, "updated": args.updated, "batch": args.batch,
                       "rounds": args.rounds, "durability": "sync", "storage": "embedded",
                       "bounded_disk_residency": True, "memory_budget": MEMORY_BUDGET,
                       "target_predicate": "k2" if args.indexed_target else "id",
                       "recovery_handler_timeout_ms": CHECKPOINT_HANDLER_TIMEOUT_MS,
                       "seed_binary": engine(seed_binary, args.baseline_revision if not args.seed_with else None)},
        "baseline": engine(args.baseline, args.baseline_revision),
        "candidate": engine(candidate, args.candidate_revision) if candidate else None,
        "runs": [],
    }

    def save():
        (args.out / REPORT).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    save()
    try:
        matrix = cases(args.main_only)
        fixture_root = args.fixtures_from.resolve() if args.fixtures_from else args.out
        fixtures = {indexes: fixture_root / f"seed-{indexes}" for indexes in {cell[0] for cell in matrix}}
        if args.fixtures_from:
            previous = json.loads((fixture_root / REPORT).read_text(encoding="utf-8"))
            conditions = previous["conditions"]
            if (conditions["rows"] != args.rows or not conditions.get("bounded_disk_residency")
                    or any(not p.is_dir() for p in fixtures.values())):
                raise RuntimeError("the supplied output does not contain the requested fixtures")
            report["conditions"]["seed_binary"] = previous["conditions"]["seed_binary"]
        else:
            base = args.out / "seed-0"
            seed(seed_binary, base, args.out / "seed-0.log", args.rows)
            for indexes, folder in sorted(fixtures.items()):
                if indexes:
                    add_indexes(seed_binary, folder, args.out / f"seed-{indexes}.log", base, indexes)
        save()
        print(f"Fixtures ready under {fixture_root}", flush=True)
        for indexes, profile, changed, reader in matrix:
            case = f"{indexes}-btree-{profile}-{'key' if changed else 'payload'}-r{int(reader)}"
            for index in range(args.rounds):
                pair = [("baseline", args.baseline)]
                if candidate:
                    pair.append(("candidate", candidate))
                    if index % 2:
                        pair.reverse()
                for label, binary in pair:
                    tag = f"{case}-{index + 1:02d}-{label}"
                    record = run_case(binary, fixtures[indexes], args.out / f"{tag}.log",
                                      args.out / f"{tag}-recovery.log", args, indexes, profile, changed, reader)
                    report["runs"].append((case, label, index, record))
                    save()
                    print(f"{tag}: {record['p50_ms']:.2f} ms p50, "
                          f"{record['rows_per_second']:.0f} rows/s, verified", flush=True)
        report["summary"] = summarize(report["runs"], bool(candidate))
        report["status"] = "valid"
    except BaseException as error:
        report.update(status="invalid", error=str(error))
        raise
    finally:
        save()


if __name__ == "__main__":
    main()
