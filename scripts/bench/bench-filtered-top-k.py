import argparse
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time

import psutil

MIB = 1024**2
SAMPLE = "SELECT id FROM travelers WHERE city = $1 ORDER BY id DESC LIMIT 10"
TOTALS = "SELECT COUNT(*) AS n, SUM(fare) AS total, AVG(fare) AS mean FROM travelers WHERE city = $1"


def query(port, sql, params=()):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    try:
        connection.request("POST", "/query", json.dumps({"query": sql, "params": params}),
                           {"Content-Type": "application/json"})
        response = connection.getresponse()
        body = json.load(response)
        if response.status != 200 or body.get("error"):
            raise RuntimeError(f"HTTP {response.status}: {str(body)[:500]}")
        return [row["values"] for row in body["result"]["records"]]
    finally:
        connection.close()


def measure(process, port, count):
    baseline = process.memory_info().rss
    peak = baseline
    stop = threading.Event()

    def sample():
        nonlocal peak
        while not stop.wait(0.005):
            peak = max(peak, process.memory_info().rss)

    sampler = threading.Thread(target=sample)
    sampler.start()
    try:
        start = time.perf_counter()
        rows = query(port, SAMPLE, ["Paris"])
        elapsed = time.perf_counter() - start
        peak = max(peak, process.memory_info().rss)
    finally:
        stop.set()
        sampler.join()
    ids = [row["id"] for row in rows]
    if ids != list(range(count, count - 20, -2)):
        raise AssertionError(f"Incorrect top ten IDs: {ids}")
    matches = count // 2
    totals = query(port, TOTALS, ["Paris"])
    expected = {"n": matches, "total": matches * (matches + 1), "mean": matches + 1}
    if len(totals) != 1 or any(totals[0][key] != value for key, value in expected.items()):
        raise AssertionError(f"Incorrect filtered aggregate: {totals}")
    return {"rows": count, "orderedIds": ids, "aggregate": expected,
            "elapsedMs": round(elapsed * 1000, 2), "baselineBytes": baseline,
            "peakBytes": peak, "additionalBytes": peak - baseline}


def run(binary, count, directory):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        "SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP", "COMSPEC", "NUMBER_OF_PROCESSORS"}}
    env.update(HOME=directory, USERPROFILE=directory, REDDB_MEMORY_BUDGET=str(64 * MIB))
    cmd = [str(binary), "server", "--no-auth", "--http", "--http-bind", f"127.0.0.1:{port}",
           "--path", str(Path(directory) / "test.rdb")]
    with subprocess.Popen(cmd, cwd=directory, env=env, stdout=subprocess.DEVNULL,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as server:
        try:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                if server.poll() is not None:
                    raise RuntimeError(f"Server exited with {server.returncode}")
                try:
                    query(port, "SELECT 1")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("Server readiness")
            query(port, "CREATE TABLE travelers (id INT PRIMARY KEY, city TEXT, fare INT, note TEXT)")
            for start in range(1, count + 1, 1000):
                values = ",".join(
                    f"({i}, '{'Rome' if i % 2 else 'Paris'}', {i}, 'Paris trip FDD-12313')"
                    for i in range(start, min(count + 1, start + 1000))
                )
                query(port, "INSERT INTO travelers (id, city, fare, note) VALUES " + values)
            time.sleep(1.5)
            return measure(psutil.Process(server.pid), port, count)
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()


def main():
    parser = argparse.ArgumentParser(description="Benchmark a local RedDB binary with Python and psutil")
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--rows", type=int, nargs="+", default=[500_000, 5_000_000])
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    failed = False
    for count in args.rows:
        if count < 20 or count % 2:
            parser.error("Use even row counts of at least 20")
        with tempfile.TemporaryDirectory(prefix="reddb-top-k-") as directory:
            result = run(binary, count, directory)
        print(json.dumps(result), flush=True)
        failed |= result["additionalBytes"] >= 10 * MIB
    if failed:
        raise SystemExit("Filtered top ten used at least 10 MiB of additional resident memory")


if __name__ == "__main__":
    main()
