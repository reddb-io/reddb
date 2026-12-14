"""Summarize correlated latency samples from the private Linux benchmark build."""
import csv
import gzip
import json
import math
import statistics
import sys

PHASES = (
    "client", "admission_queue", "key_lock", "publication_lock", "wal_frame_sync",
    "superblock_sync", "other_wal", "other_kv", "other_route", "outside_route_and_queue",
)


def summarize(path, unavailable=()):
    samples = []
    frame_calls = superblock_calls = 0
    with gzip.open(path, "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            client = float(row["client_ms"])
            queue, route, kv, key, publication, wal, frame, superblock = (
                int(row[field + "_ns"]) / 1e6 for field in (
                    "queue", "route", "kv", "key_wait", "publication_wait",
                    "wal", "frame_sync", "superblock_sync",
                )
            )
            phases = (client, queue, key, publication, frame, superblock,
                      wal - frame - superblock, kv - key - publication - wal,
                      route - kv, client - queue - route)
            if min(phases) < -0.001:
                raise ValueError("Overlapping spans or invalid clock readings")
            samples.append(phases)
            frame_calls += int(row["frame_count"])
            superblock_calls += int(row["superblock_count"])
    samples.sort(key=lambda row: row[0])
    def average(rows):
        return dict(zip(PHASES, map(statistics.fmean, zip(*rows))))
    count = len(samples)
    attempts = [(row[0], row) for row in samples]
    attempts.extend((error["clientMs"], None) for error in unavailable)
    attempts.sort(key=lambda pair: pair[0])
    latency, matched = attempts[math.ceil(len(attempts) * .99) - 1]
    return {
        "requests": count, "frame_sync_calls": frame_calls,
        "superblock_sync_calls": superblock_calls, "mean_ms": average(samples),
        "all_attempts_p99_ms": latency,
        "all_attempts_p99_phases_ms": dict(zip(PHASES, matched)) if matched else None,
        "p99_request_ms": dict(zip(PHASES, samples[math.ceil(count * .99) - 1])),
        "slowest_one_percent_mean_ms": average(samples[-math.ceil(count / 100):]),
    }


if __name__ == "__main__":
    unavailable = []
    if len(sys.argv) > 2:
        with open(sys.argv[2], encoding="utf-8") as stream:
            unavailable = json.load(stream)
    print(json.dumps(summarize(sys.argv[1], unavailable), indent=2))
