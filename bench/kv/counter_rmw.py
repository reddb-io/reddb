"""Benchmark signed KV counters against a fresh local server, then verify crash recovery."""

import argparse
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path

from compare import ProtocolError, RedClient, percentile

WORKERS = 8
OPERATIONS = 256
COLLECTION = "cnt"


def client(port):
    connection = RedClient("127.0.0.1", port, COLLECTION, query=True)
    connection.connection.sock.settimeout(120)
    return connection


def query(connection, statement):
    result = connection.request("POST", "/query", {"query": statement})
    return result["result"]["records"][0]["values"]


def value(connection, statement):
    raw = query(connection, statement)["value"]
    return int(raw["$int"]) if isinstance(raw, dict) else raw


@contextmanager
def server(binary, directory, port):
    environment = dict(os.environ, REDDB_DURABILITY="sync", REDDB_DURABILITY_MODE="sync",
                       REDDB_TELEMETRY_ENABLED="false", RUST_LOG="error")
    with (directory / "server.log").open("ab") as log:
        process = subprocess.Popen(
            [binary, "server", "--http", "--http-bind", f"127.0.0.1:{port}",
             "--path", directory / "counter.rdb"], env=environment, stdout=log, stderr=log)
    try:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"server exited with {process.returncode}")
            try:
                with closing(client(port)) as connection:
                    connection.request("GET", "/health")
                break
            except (OSError, ProtocolError):
                time.sleep(0.1)
        else:
            raise TimeoutError("server startup")
        yield
    finally:
        process.kill()
        process.wait(timeout=15)


def measure(port, verb, keys, refresh):
    sign = 1 if verb == "INCR" else -1
    suffix = " EXPIRE 600000 ms" if refresh else ""
    tag_clause = "" if refresh else " TAGS ['daily']"
    names = [f"k{keys}_{verb.lower()}_{int(refresh)}_{i}" for i in range(keys)]
    with closing(client(port)) as admin:
        for key in names:
            query(admin, f"KV PUT cnt.{key} = 0 EXPIRE 600000 ms{tag_clause}")
    started = []
    gate = threading.Barrier(WORKERS + 1, action=lambda: started.append(time.perf_counter_ns()))

    def lane(worker):
        key = names[worker % keys]
        results = []
        with closing(client(port)) as connection:
            value(connection, f"KV GET cnt.{key}")
            gate.wait(timeout=30)
            for _ in range(worker, OPERATIONS, WORKERS):
                begin = time.perf_counter_ns()
                count = value(connection, f"KV {verb} cnt.{key}{suffix}")
                results.append((count, (time.perf_counter_ns() - begin) / 1e6))
        return key, results

    with ThreadPoolExecutor(WORKERS) as pool:
        futures = [pool.submit(lane, worker) for worker in range(WORKERS)]
        gate.wait(timeout=30)
        batches = [future.result() for future in futures]
        elapsed_ms = (time.perf_counter_ns() - started[0]) / 1e6
    returned = {key: [] for key in names}
    latencies = []
    for key, batch in batches:
        for count, latency in batch:
            returned[key].append(sign * count)
            latencies.append(latency)
    assert len(latencies) == OPERATIONS
    expected = {}
    for key, counts in returned.items():
        assert sorted(counts) == list(range(1, len(counts) + 1)), key
        expected[key] = (sign * len(counts), [] if refresh else ["daily"])
    sample = dict(verb=verb, workers=WORKERS, keys=keys, refresh_ttl=refresh, ops=OPERATIONS,
                  elapsed_ms=elapsed_ms, p99_ms=percentile(latencies, 0.99))
    return sample, expected


def run(binary, directory, legacy_step):
    with socket.socket() as picker:
        picker.bind(("127.0.0.1", 0))
        port = picker.getsockname()[1]
    step = 9_007_199_254_740_993
    expected_step = step - int(legacy_step)
    maximum = 2**63 - 1
    samples, expected = [], {}
    with server(binary, directory, port):
        with closing(client(port)) as admin:
            query(admin, "CREATE KV cnt")
        for keys, refresh in [(1, False), (8, False), (1, True)]:
            for verb in ["INCR", "DECR"]:
                sample, final = measure(port, verb, keys, refresh)
                samples.append(sample)
                expected.update(final)
        with closing(client(port)) as admin:
            for verb, key, sign in [("INCR", "hi", 1), ("DECR", "lo", -1)]:
                assert value(admin, f"KV {verb} cnt.{key} BY {step}") == sign * expected_step
                assert value(admin, f"KV {verb} cnt.{key}lim BY {maximum}") == sign * maximum
                if sign < 0:
                    assert value(admin, "KV DECR cnt.lolim") == -maximum - 1
                try:
                    value(admin, f"KV {verb} cnt.{key}lim")
                except ProtocolError as error:
                    assert "overflow" in str(error).lower(), error
                else:
                    raise AssertionError(f"{verb} accepted overflow")
            query(admin, "KV PUT cnt.ttl = 0 EXPIRE 1200 ms TAGS ['short']")
            assert value(admin, "KV DECR cnt.ttl") == -1
    with server(binary, directory, port), closing(client(port)) as admin:
        for key, (count, tags) in expected.items():
            row = query(admin, f"KV GET cnt.{key}")
            assert (row["value"], row["tags"]) == (count, tags), (key, row)
        for key, count in [("hi", expected_step), ("lo", -expected_step),
                           ("hilim", maximum), ("lolim", -maximum - 1)]:
            assert value(admin, f"KV GET cnt.{key}") == count, key
        deadline = time.monotonic() + 15
        while value(admin, "KV GET cnt.ttl") is not None:
            if time.monotonic() > deadline:
                raise AssertionError("counter did not expire after restart")
            time.sleep(0.1)
        assert value(admin, "KV INCR cnt.ttl") == 1
    return dict(cases=samples, recovered_keys=len(expected), large_step=expected_step,
                ttl_restart=True, overflow_unchanged=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--legacy-step", action="store_true", help="expect the 1.45.0 rounding bug")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(run(args.binary.resolve(), Path(directory), args.legacy_step)))
