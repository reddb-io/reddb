#!/usr/bin/env python3
"""Measure indexed DELETE and INSERT cycles in a persistent paged RedDB."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from multimodal_join import query, server, values


TABLE = "update_bench"
COLUMNS = ("id", "k1", "k2", "k3", "k4", "payload")


def row(key, offset=0):
    return key, key + offset, 3 * key, -key, 7 * key, 0


def checked_write(client, sql, affected):
    actual = query(client, sql).get("affected_rows")
    if actual != affected:
        raise RuntimeError(f"expected {affected} affected rows, got {actual}")


def insert(client, count, batch, offset=0):
    column_list = ",".join(COLUMNS)
    for first in range(0, count, batch):
        last = min(first + batch, count)
        tuples = ",".join("(" + ",".join(map(str, row(key, offset))) + ")" for key in range(first, last))
        checked_write(client, f"INSERT INTO {TABLE} ({column_list}) VALUES {tuples}", last - first)


def delete(client, count, batch):
    for first in range(0, count, batch):
        last = min(first + batch, count)
        checked_write(client, f"DELETE FROM {TABLE} WHERE id >= {first} AND id < {last}", last - first)


def checkpoint(client):
    client.request("POST", "/checkpoint")


def verify(client, rows, changed, generation, deleted=False):
    first = changed if deleted else 0
    records = values(client, f"SELECT {','.join(COLUMNS)} FROM {TABLE} ORDER BY id")
    if len(records) != rows - first:
        raise RuntimeError("row count mismatch")
    for key, record in enumerate(records, first):
        expected = row(key, generation * rows if key < changed else 0)
        if record != dict(zip(COLUMNS, expected)):
            raise RuntimeError(f"row {key} mismatch")
    for key in (0, changed - 1):
        old_key = key + (generation - 1) * rows
        if values(client, f"SELECT id FROM {TABLE} WHERE k1 = {old_key}"):
            raise RuntimeError(f"retired secondary key {old_key} is still visible")
        new_key = key + generation * rows
        if not deleted and values(client, f"SELECT id FROM {TABLE} WHERE k1 = {new_key}") != [{"id": key}]:
            raise RuntimeError(f"replacement secondary key {new_key} is missing")
    if values(client, f"SELECT id FROM {TABLE} WHERE k2 = {3 * (rows - 1)}") != [{"id": rows - 1}]:
        raise RuntimeError("unmodified secondary key is missing")


def timed(directory, process, work):
    before = process.io_counters()
    start = time.perf_counter_ns()
    work()
    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
    after = process.io_counters()
    return {
        "elapsed_ms": elapsed_ms,
        "process_read_bytes": after.read_bytes - before.read_bytes,
        "process_write_bytes": after.write_bytes - before.write_bytes,
        "database_bytes": (directory / "join.rdb").stat().st_size,
        "wal_bytes": (directory / "join.rdb-uwal").stat().st_size,
    }


def run(binary, directory, options, indexes):
    database = directory / "join.rdb"
    counts = {"initial_database_bytes": database.stat().st_size, "cycles": []}
    with server(binary, directory, "live") as (client, process):
        for generation in range(1, options.cycles + 1):
            cycle = {"generation": generation}
            cycle["delete"] = timed(directory, process, lambda: delete(client, options.changed, 64))
            cycle["checkpoint_delete"] = timed(directory, process, lambda: checkpoint(client))
            verify(client, options.rows, options.changed, generation, deleted=True)
            cycle["insert"] = timed(
                directory, process, lambda: insert(client, options.changed, 64, generation * options.rows)
            )
            verify(client, options.rows, options.changed, generation)
            if generation < options.cycles:
                cycle["checkpoint_insert"] = timed(directory, process, lambda: checkpoint(client))
            counts["cycles"].append(cycle)

    with server(binary, directory, "replay") as (client, process):
        verify(client, options.rows, options.changed, options.cycles)
        counts["cycles"][-1]["checkpoint_insert_replayed"] = timed(
            directory, process, lambda: checkpoint(client)
        )
    with server(binary, directory, "reopened") as (client, _):
        verify(client, options.rows, options.changed, options.cycles)
        checkpoint(client)

    counts["final_database_bytes"] = database.stat().st_size
    counts["offline_scrub"] = {
        command: json.loads(subprocess.check_output(
            [str(binary), command, "--source", str(database), "--json"], text=True
        ))
        for command in ("scrub-paged", "scrub-paged-trees")
    }
    if not all(result.get("ok") for result in counts["offline_scrub"].values()):
        raise RuntimeError(f"offline check failed with {indexes} secondary indexes")
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--changed", type=int, default=8192)
    parser.add_argument("--cycles", type=int, default=3)
    options = parser.parse_args()
    if not 0 < options.changed < options.rows or options.cycles < 1:
        parser.error("require 0 < changed < rows and at least one cycle")

    binary, root = options.binary.resolve(strict=True), options.out.resolve()
    root.mkdir()
    os.environ["REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES"] = "0"
    seed = root / "seed"
    seed.mkdir()
    with server(binary, seed, "seed") as (client, _):
        query(client, f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, k1 INTEGER, k2 INTEGER,"
                      "k3 INTEGER, k4 INTEGER, payload INTEGER)")
        insert(client, options.rows, 512)
        checkpoint(client)

    report = {"rows": options.rows, "changed": options.changed, "cycles": options.cycles, "results": {}}
    for indexes in (0, 4):
        directory = root / f"indexes-{indexes}"
        shutil.copytree(seed, directory)
        if indexes:
            with server(binary, directory, "indexes") as (client, _):
                for index in range(1, indexes + 1):
                    query(client, f"CREATE INDEX update_k{index} ON {TABLE} (k{index}) USING BTREE")
                checkpoint(client)
        report["results"][str(indexes)] = run(binary, directory, options, indexes)
        (root / "page-churn.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
