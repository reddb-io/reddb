#!/usr/bin/env python3
"""Compare selective RQL table/document joins on a local persistent RedDB."""

import argparse
import base64
import contextlib
import hashlib
import json
import os
import platform
import random
import socket
import statistics
import subprocess
import threading
import time
from pathlib import Path

import psutil

from read_paths import RedClient, query


CASES = ("join", "projected", "prefiltered")


class ResultMismatch(RuntimeError):
    pass


def literal(value):
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def owner_key(index, key_type):
    return f"chave-{index:05d}-café" if key_type == "text" else index


def queries(keys):
    select = "SELECT o.id AS owner, p.seq AS seq FROM "
    join = " p JOIN join_owners o ON p.owner = o.id ORDER BY owner, seq"
    source = "FROM join_documents"
    projected = f"SELECT owner, seq {source}"
    key_list = ",".join(map(literal, keys))
    selection = f"{source} WHERE owner IN ({key_list})"
    probe = f"SELECT owner, seq {selection}"
    rid_probe = f"SELECT owner, seq, rid {selection} ORDER BY owner, seq"
    return {
        "join": select + "join_documents" + join,
        "projected": select + f"({projected})" + join,
        "prefiltered": select + f"({probe})" + join,
    }, probe, rid_probe


def values(client, sql):
    return [row["values"] for row in query(client, sql)["result"]["records"]]


def check_rows(rows, expected, case):
    if rows != expected or any(type(row[field]) is not type(want[field])
                               for row, want in zip(rows, expected)
                               for field in ("owner", "seq")):
        raise ResultMismatch(f"incorrect results for {case}: {rows[:20]}")


@contextlib.contextmanager
def server(binary, directory, name, log_filter="warn"):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = {
        **os.environ,
        "REDDB_BGWRITER": "0",
        "REDDB_DURABILITY": "sync",
        "REDDB_DURABILITY_MODE": "sync",
        "REDDB_MEMORY_BUDGET": "1GiB",
        "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false",
        "RUST_LOG": log_filter,
    }
    with (directory / f"{name}.log").open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "server", "--bind", f"127.0.0.1:{port}", "--path",
             str(directory / "join.rdb"), "--storage-preset", "embedded",
             "--bounded-disk-residency", "--http-handler-timeout-ms", "120000",
             "--no-log-file"],
            cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            deadline = time.monotonic() + 120
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    client = RedClient("127.0.0.1", port, "join_documents")
                except OSError:
                    time.sleep(0.05)
                    continue
                try:
                    if client.request("GET", "/health/live").get("phase") == "ready":
                        if client.request("GET", "/stats").get("paged_mode") is not True:
                            raise RuntimeError("expected paged storage")
                        yield client, psutil.Process(process.pid)
                        return
                finally:
                    client.close()
                time.sleep(0.05)
            raise RuntimeError(f"server did not become ready, see {log.name}")
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=30)


def seed(client, documents, body_bytes, keys, key_type, matches_per_key=2):
    sql_type = "TEXT" if key_type == "text" else "INTEGER"
    query(client, f"CREATE TABLE join_owners (id {sql_type} PRIMARY KEY)")
    query(client, "INSERT INTO join_owners (id) VALUES " + ",".join(f"({literal(k)})" for k in keys))
    query(client, "CREATE DOCUMENT join_documents")
    rng = random.Random(3067)
    expected = []
    match_stride = 2 * (documents // 16)
    for start in range(0, documents, 64):
        batch = []
        for seq in range(start, min(start + 64, documents)):
            owner = owner_key(seq // 2, key_type)
            # Keep seq=2 unmatched for the post-checkpoint update scenario.
            key_index, offset = divmod(seq, match_stride)
            if key_index < len(keys) - 1 and 3 <= offset <= matches_per_key:
                owner = keys[key_index]
            body = base64.b64encode(rng.randbytes((body_bytes * 3 + 3) // 4))
            doc = {"seq": seq, "body": body[:body_bytes].decode("ascii")}
            # Nonmatches include both NULL and missing keys.
            if seq % 2 == 0 or owner in keys:
                doc["owner"] = owner
            elif seq % 4 == 1:
                doc["owner"] = None
            if owner in keys:
                expected.append({"owner": owner, "seq": seq})
            batch.append("(" + json.dumps(doc, separators=(",", ":")) + ")")
        response = query(client, "INSERT INTO join_documents DOCUMENT VALUES " + ",".join(batch))
        if response.get("affected_rows") != len(batch):
            raise RuntimeError(f"incomplete fixture at sequence {start}")

    query(client, "CREATE INDEX join_document_owner ON join_documents (owner) USING HASH")
    client.request("POST", "/checkpoint")
    return expected


def measure(client, process, statements, expected, case):
    start_rss = process.memory_info().rss
    before_reads = process.io_counters().read_bytes
    peak_rss = start_rss
    stop = threading.Event()

    def sample():
        nonlocal peak_rss
        while not stop.wait(0.002):
            peak_rss = max(peak_rss, process.memory_info().rss)

    sampler = threading.Thread(target=sample)
    sampler.start()
    try:
        start = time.perf_counter_ns()
        rows = [row for statement in statements for row in values(client, statement)]
        elapsed = time.perf_counter_ns() - start
        read_bytes = process.io_counters().read_bytes - before_reads
        check_rows(rows, expected, case)
    finally:
        stop.set()
        sampler.join()
    return {
        "ms": elapsed / 1e6,
        "process_read_bytes": read_bytes,
        "rss_bytes_before": start_rss,
        "rss_bytes_peak": max(peak_rss, process.memory_info().rss),
        "verified_rows": len(rows),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--out", type=Path, required=True, help="New directory for the database and report")
    parser.add_argument("--documents", type=int, default=16000)
    parser.add_argument("--body-bytes", type=int, default=3072)
    parser.add_argument("--key-type", choices=("integer", "text"), default="integer")
    parser.add_argument("--matches-per-key", type=int, default=2,
                        help="Documents matching each of the eight populated probe keys")
    parser.add_argument("--fixture-only", action="store_true",
                        help="Create a checkpointed fixture for the paired benchmark")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--warm-queries", type=int, default=8)
    args = parser.parse_args()
    if not (64 <= args.documents <= 100000 and 0 < args.body_bytes <= 4096
            and 2 <= args.matches_per_key < 2 * (args.documents // 16)
            and 1 <= args.rounds <= 30 and 0 <= args.warm_queries <= 30):
        parser.error("invalid bounded workload")

    binary = args.binary.resolve(strict=True)
    directory = args.out.resolve()
    step = args.documents // 16
    keys = [owner_key(index, args.key_type)
            for index in [i * step for i in range(8)] + [args.documents]]
    statements, probe, rid_probe = queries(keys)
    binary_hash = hashlib.sha256()
    with binary.open("rb") as executable:
        for chunk in iter(lambda: executable.read(1024 * 1024), b""):
            binary_hash.update(chunk)
    directory.mkdir()
    report = {
        "revision": args.revision,
        "binary_sha256": binary_hash.hexdigest(),
        "platform": platform.platform(),
        "documents": args.documents,
        "body_bytes_per_document": args.body_bytes,
        "key_type": args.key_type,
        "matches_per_key": args.matches_per_key,
        "owner_ids": keys,
        "queries": statements,
        "samples": [],
        "complete": False,
    }
    try:
        with server(binary, directory, "fixture") as (client, _):
            expected = seed(client, args.documents, args.body_bytes, keys, args.key_type,
                            args.matches_per_key)
        report["expected_rows"] = expected
        if args.fixture_only:
            report["complete"] = True
            return
        for round_index in range(args.rounds):
            # Rotate the first case in each round. Each first request uses a
            # fresh server process and the same checkpointed data file.
            for position in range(len(CASES)):
                case = CASES[(round_index + position) % len(CASES)]
                with server(binary, directory, f"{round_index}-{case}") as (client, process):
                    sql = (statements[case],)
                    first = measure(client, process, sql, expected, case)
                    warm = [measure(client, process, sql, expected, case)
                            for _ in range(args.warm_queries)]
                    report["samples"].append({"round": round_index, "case": case,
                                              "first": first, "warm": warm})
                    print(case, round_index, first, flush=True)
        with server(binary, directory, "explain") as (client, _):
            report["plans"] = {case: values(client, "EXPLAIN " + statement)
                               for case, statement in statements.items()}
            report["plans"]["document_probe"] = values(client, "EXPLAIN " + probe)
            candidates = values(client, rid_probe)
            check_rows([{"owner": row["owner"], "seq": row["seq"]} for row in candidates],
                       expected, "known RID setup")
            if any(type(row["rid"]) is not int for row in candidates):
                raise RuntimeError("expected native document RIDs")
        # Measure just document fetches after candidate selection. Keep this
        # diagnostic separate from the three end-to-end joins.
        rid_sql = [f"SELECT owner, seq FROM join_documents WHERE rid = {row['rid']}"
                   for row in candidates]
        report["known_rids"] = {"queries": rid_sql, "samples": []}
        for round_index in range(args.rounds):
            with server(binary, directory, f"{round_index}-known-rids") as (client, process):
                try:
                    result = measure(client, process, rid_sql, expected, "known RIDs")
                except ResultMismatch as error:
                    report["known_rids"]["mismatch"] = str(error)
                    print(str(error), flush=True)
                    break
                report["known_rids"]["samples"].append(result)
                print("known RIDs", round_index, result, flush=True)
        report["median_first"] = {
            case: {metric: statistics.median(sample["first"][metric] for sample in report["samples"]
                                             if sample["case"] == case)
                   for metric in ("ms", "process_read_bytes", "rss_bytes_before", "rss_bytes_peak")}
            for case in CASES
        }
        report["complete"] = True
    finally:
        (directory / "result.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
