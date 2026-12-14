#!/usr/bin/env python3
"""Pair two RedDB builds on the unchanged multimodal join fixture and SQL."""

import argparse
import hashlib
import json
import re
import shutil
import statistics
import time
from pathlib import Path

from multimodal_join import check_rows, literal, measure, query, server, values


TRACE_FILTER = "warn,reddb_server::runtime::query_exec::join::paged_documents=debug"


def dirty_workload(fixture):
    keys = fixture["owner_ids"]
    documents = fixture["documents"]
    inserted = {"owner": keys[0], "seq": documents,
                "body": "x" * fixture["body_bytes_per_document"]}
    statements = [
        f"INSERT INTO join_documents DOCUMENT VALUES ({json.dumps(inserted)})",
        f"UPDATE join_documents SET owner = {literal(keys[-1])} WHERE seq = 0",
        f"UPDATE join_documents SET owner = {literal(keys[0])} WHERE seq = 2",
        "DELETE FROM join_documents WHERE seq = 1",
    ]
    expected = [row for row in fixture["expected_rows"] if row["seq"] not in (0, 1)]
    expected.extend([
        {"owner": keys[0], "seq": documents},
        {"owner": keys[-1], "seq": 0},
        {"owner": keys[0], "seq": 2},
    ])
    return statements, sorted(expected, key=lambda row: (row["owner"], row["seq"]))


def join_trace(log):
    trace = log.read_text(encoding="utf-8")
    matches = re.findall(r"paged HASH document join.*?(candidates=\d+[^\r\n]*)", trace)
    if not matches:
        return {}
    return {name: int(value) for name, value in re.findall(r"(\w+)=(\d+)", matches[-1])}


def pending_updates(fixture, count):
    start = 3
    end = start + count
    if end > fixture["documents"] or any(
        start <= row["seq"] < end for row in fixture["expected_rows"]
    ):
        raise ValueError("the pending batch must fit between seq=2 and the next join match")
    scope = f"seq >= {start} AND seq < {end}"
    owner = literal("__pending_only__")
    return (
        f"UPDATE join_documents SET owner = {owner} WHERE {scope}",
        f"SELECT COUNT(*) AS pending_count FROM join_documents WHERE {scope} AND owner = {owner}",
    )


def verify_pending(client, sql, expected):
    rows = values(client, sql)
    count = rows[0].get("pending_count") if len(rows) == 1 else None
    if type(count) is not int or count != expected:
        raise RuntimeError(f"expected {expected} pending updates: {rows}")
    return count


def binary_identity(binary, revision):
    digest = hashlib.sha256()
    with binary.open("rb") as executable:
        for chunk in iter(lambda: executable.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"revision": revision, "binary_sha256": digest.hexdigest()}


def copy_database(source, target):
    target.mkdir()
    shutil.copy2(source / "join.rdb", target / "join.rdb")
    wal = source / "join.rdb-uwal"
    if wal.exists():
        shutil.copy2(wal, target / wal.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for case in ("before", "after"):
        parser.add_argument(f"--{case}", required=True, type=Path)
        parser.add_argument(f"--{case}-revision", required=True)
    parser.add_argument("--fixture", type=Path, required=True,
                        help="Completed multimodal_join.py output directory")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--warm-queries", type=int, default=8)
    parser.add_argument("--dirty", action="store_true",
                        help="Commit inserts, updates and a delete after the checkpoint")
    parser.add_argument("--pending-updates", type=int, default=0,
                        help="Additional nonmatching document updates with --dirty")
    args = parser.parse_args()
    if not (1 <= args.rounds <= 30 and 0 <= args.warm_queries <= 30):
        parser.error("invalid repetition count")
    fixture = json.loads((args.fixture / "result.json").read_text(encoding="utf-8"))
    if not fixture["complete"]:
        parser.error("incomplete fixture")
    statement = fixture["queries"]["join"]
    clean = fixture["expected_rows"]
    writes, expected = dirty_workload(fixture) if args.dirty else ([], clean)
    write_counts = [1] * len(writes)
    pending_query = None
    if args.pending_updates:
        if not args.dirty or args.pending_updates < 0:
            parser.error("--pending-updates requires --dirty and a positive count")
        try:
            extra_write, pending_query = pending_updates(fixture, args.pending_updates)
        except ValueError as error:
            parser.error(str(error))
        writes.append(extra_write)
        write_counts.append(args.pending_updates)
    cases = {
        "before": (args.before.resolve(strict=True), args.before_revision),
        "after": (args.after.resolve(strict=True), args.after_revision),
    }
    directory = args.out.resolve()
    directory.mkdir()
    report = {
        "statement": statement,
        "expected_rows": expected,
        "documents": fixture["documents"],
        "body_bytes_per_document": fixture["body_bytes_per_document"],
        "key_type": fixture.get("key_type", "integer"),
        "matches_per_key": fixture.get("matches_per_key", 2),
        "uncheckpointed_writes": writes,
        "acknowledged_document_mutations": sum(write_counts),
        "pending_updates": args.pending_updates,
        "engines": {name: binary_identity(*engine) for name, engine in cases.items()},
        "publication": {},
        "samples": [],
        "complete": False,
    }
    try:
        for name, (binary, _) in cases.items():
            work = directory / name
            copy_database(args.fixture, work)
            original_size = (work / "join.rdb").stat().st_size
            with server(binary, work, "publication", TRACE_FILTER if writes else "warn") as (client, process):
                check_rows(values(client, statement), clean, f"{name} before checkpoint")
                start = time.perf_counter_ns()
                client.request("POST", "/checkpoint")
                elapsed = time.perf_counter_ns() - start
                checkpoint_size = (work / "join.rdb").stat().st_size
                if writes:
                    wal = work / "join.rdb-uwal"
                    checkpoint_wal_bytes = wal.stat().st_size
                    for sql, affected in zip(writes, write_counts):
                        if query(client, sql).get("affected_rows") != affected:
                            raise RuntimeError(f"expected {affected} changed documents: {sql[:120]}")
                    live = measure(client, process, (statement,), expected, f"{name} live writes")
                    if pending_query:
                        live_pending_updates = verify_pending(client, pending_query, args.pending_updates)
            report["publication"][name] = {
                "ms": elapsed / 1e6, "file_bytes_before": original_size,
                "file_bytes_after": checkpoint_size,
            }
            if writes:
                wal_bytes = wal.stat().st_size
                if wal_bytes <= checkpoint_wal_bytes:
                    raise RuntimeError("the writes were not left in the WAL")
                report["publication"][name]["pending_wal_bytes"] = wal_bytes
                report["publication"][name]["live_query"] = live
                trace = join_trace(work / "publication.log")
                report["publication"][name]["live_resident_postings"] = trace.get("resident_postings", 0)
                report["publication"][name]["live_resident_rows"] = trace.get("resident_rows")
                if "projected_records" in trace:
                    report["publication"][name]["live_projected_records"] = trace["projected_records"]
                if pending_query:
                    report["publication"][name]["live_pending_updates"] = live_pending_updates

        with server(cases["after"][0], directory / "after", "verify", TRACE_FILTER) as (client, _):
            check_rows(values(client, statement), expected, "published candidate")
        trace = join_trace(directory / "after" / "verify.log")
        if not trace:
            raise RuntimeError("candidate did not use the published document postings")
        report["candidate_postings"] = trace["candidates"]
        for field in ("retained_bytes", "projected_records", "load_us", "materialization_us"):
            if field in trace:
                report[f"candidate_{field}"] = trace[field]
        if writes:
            report["replay_resident_postings"] = trace.get("resident_postings", 0)
            report["replay_resident_rows"] = trace.get("resident_rows")
            if not (report["publication"]["after"]["live_resident_postings"]
                    and report["replay_resident_postings"]):
                raise RuntimeError("candidate did not batch the resident writes and WAL replay")
        if pending_query:
            live_rows = report["publication"]["after"]["live_resident_rows"] or 0
            if min(live_rows, trace.get("resident_rows", 0)) < args.pending_updates:
                raise RuntimeError("candidate did not examine the whole pending batch")

        for round_index in range(args.rounds):
            order = tuple(cases) if round_index % 2 == 0 else tuple(reversed(cases))
            for name in order:
                binary, _ = cases[name]
                with server(binary, directory / name, f"round-{round_index}") as (client, process):
                    first = measure(client, process, (statement,), expected, name)
                    warm = [measure(client, process, (statement,), expected, name)
                            for _ in range(args.warm_queries)]
                    if pending_query and round_index == 0:
                        report["publication"][name]["replayed_pending_updates"] = verify_pending(
                            client, pending_query, args.pending_updates)
                report["samples"].append({"round": round_index, "case": name,
                                          "first": first, "warm": warm})
                print(name, round_index, first, flush=True)
        report["median_first"] = {
            name: {metric: statistics.median(sample["first"][metric]
                                             for sample in report["samples"] if sample["case"] == name)
                   for metric in ("ms", "process_read_bytes", "rss_bytes_peak")}
            for name in cases
        }
        old_reader = directory / "old-reader"
        copy_database(directory / "after", old_reader)
        with server(cases["before"][0], old_reader, "verify", TRACE_FILTER) as (client, _):
            check_rows(values(client, statement), expected, "old reader of new checkpoint")
            if pending_query:
                verify_pending(client, pending_query, args.pending_updates)
        old_trace = join_trace(old_reader / "verify.log")
        if old_trace:
            report["old_reader_trace"] = old_trace
        report["old_reader_verified"] = True
        report["complete"] = True
    finally:
        (directory / "comparison.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
