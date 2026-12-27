#!/usr/bin/env python3
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import time

from multimodal_join import server, values
from read_paths import payload, percentile, query


def projected(seq):
    return {"seq": seq, "city": f"city-{seq % 29}", "sku": f"sku-{seq % 61}"}


def seed(client, count):
    query(client, "SET CONFIG runtime.result_cache.enabled = false")
    query(client, "SET CONFIG storage.auto_checkpoint_pages = 0")
    query(client, "CREATE DOCUMENT orders")
    for start in range(0, count, 64):
        batch = []
        for seq in range(start, min(start + 64, count)):
            row = projected(seq)
            doc = {
                "seq": seq,
                "customer": {"address": {"city": row["city"]}},
                "tags": [f"tag-{(seq + 1) % 31}-plus", f"tag-{seq % 31}"],
                "items": [{"sku": row["sku"]}, {"sku": f"sku-{(seq + 1) % 61}"}],
                "notes": payload(seq, 1024),
            }
            batch.append("(" + json.dumps(doc, separators=(",", ":")) + ")")
        response = query(client, "INSERT INTO orders DOCUMENT VALUES " + ",".join(batch))
        if response.get("affected_rows") != len(batch):
            raise RuntimeError(f"incomplete batch at sequence {start}")


def cases(count):
    probes = (0, 3, 11, 23)
    yield "nested_city", "customer.address.city = $1", [
        (f"city-{n}", range(n, count, 29)) for n in probes
    ]
    yield "exact_tag", "$1 = ANY(tags)", [
        (f"tag-{n}", range(n, count, 31)) for n in probes
    ]
    yield "first_sku", "items[0].sku = $1", [
        (f"sku-{n}", range(n, count, 61)) for n in probes
    ]
    yield "many_rows", "seq >= $1", [
        (n, range(n, count)) for n in (0, count // 8, count // 4, count // 2)
    ]


def read(client, request, expected, phase):
    start = time.perf_counter_ns()
    response = client.request("POST", "/query", request)
    elapsed_ms = (time.perf_counter_ns() - start) / 1e6
    rows = response["result"]["records"]
    if len(rows) != len(expected):
        raise RuntimeError(f"{phase} {request}: expected {len(expected)} rows, got {len(rows)}")
    for record, seq in zip(rows, reversed(expected)):
        row = record["values"]
        if row != projected(seq) or type(row["seq"]) is not int:
            raise RuntimeError(f"{phase} {request}: expected {projected(seq)}, got {row}")
    return elapsed_ms


def measure(client, phase, count, rounds, expected_checkpoints):
    if values(client, "SHOW CONFIG runtime.result_cache.enabled")[0]["value"] is not False:
        raise RuntimeError(f"{phase}: result cache must be disabled")
    results = {}
    for name, predicate, probes in cases(count):
        sql = ("SELECT seq, customer.address.city AS city, items[0].sku AS sku "
               f"FROM orders WHERE {predicate} ORDER BY seq DESC")
        samples = []
        for trial in range(rounds + 1):
            for param, expected in probes:
                elapsed = read(client, {"query": sql, "params": [param]}, expected, phase)
                if trial:
                    samples.append(elapsed)
        results[name] = {
            "parameters": [param for param, _ in probes],
            "rows": [len(expected) for _, expected in probes],
            "p50_ms": percentile(samples, 0.50),
            "p95_ms": percentile(samples, 0.95),
            "samples_ms": samples,
        }
    checkpoints = values(client, "SELECT value FROM red.stats WHERE collection = 'orders' "
                                 "AND metric = 'checkpoints_completed'")
    if checkpoints != [{"value": expected_checkpoints}]:
        raise RuntimeError(f"{phase}: expected {expected_checkpoints} checkpoints, got {checkpoints}")
    return results


def main():
    parser = argparse.ArgumentParser(
        description="Measure warm RedDB document reads over loopback HTTP, including JSON decoding."
    )
    parser.add_argument("--binary", type=Path, required=True, help="RedDB server executable")
    parser.add_argument("--documents", type=int, default=4096)
    parser.add_argument("--rounds", type=int, default=5,
                        help="Timed rounds after one warmup per parameter")
    args = parser.parse_args()
    if not (64 <= args.documents <= 65536 and 1 <= args.rounds <= 100):
        parser.error("expected 64..65536 documents and 1..100 rounds")

    with tempfile.TemporaryDirectory(prefix="reddb-document-reads-") as temp:
        directory = Path(temp)
        binary = Path(shutil.copy2(args.binary.resolve(strict=True), directory))
        digest = hashlib.sha256()
        with binary.open("rb") as executable:
            for chunk in iter(lambda: executable.read(1024 * 1024), b""):
                digest.update(chunk)
        report = {
            "binary_sha256": digest.hexdigest(),
            "documents": args.documents,
            "rounds": args.rounds,
            "warmups_per_parameter": 1,
        }
        with server(binary, directory, "initial") as (client, _):
            seed(client, args.documents)
            report["before_checkpoint"] = measure(
                client, "before_checkpoint", args.documents, args.rounds, expected_checkpoints=0
            )
            if client.request("POST", "/checkpoint").get("ok") is not True:
                raise RuntimeError("checkpoint failed")
            report["after_checkpoint"] = measure(
                client, "after_checkpoint", args.documents, args.rounds, expected_checkpoints=1
            )
        with server(binary, directory, "reopened") as (client, _):
            report["reopened"] = measure(
                client, "reopened", args.documents, args.rounds, expected_checkpoints=0
            )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
