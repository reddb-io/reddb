"""Compare two release worker binaries with the same RedWire client.

Copy session_registry.rs into crates/reddb-server/src/bin/redwire_session_bench.rs
in each source snapshot and build as described in that file. Then run:
    python bench/redwire/run.py before.exe after.exe --before-revision OLD_SHA \
        --after-revision NEW_SHA --output results.json
"""
import argparse
import hashlib
import http.client
import json
import os
import platform
import secrets
import statistics
import subprocess
import tempfile
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path


def sha256(path):
    with path.open("rb") as handle:
        digest = hashlib.sha256()
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
        return digest.hexdigest()


def stop_worker(child):
    if child.poll() is None:
        child.terminate()
    try:
        child.wait(timeout=10)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()


def start_worker(stack, root, number, binary, secret, stderr=None):
    directory = root / str(number)
    directory.mkdir()
    child = subprocess.Popen(
        [binary, "worker", directory, str(number)],
        env={**os.environ, "REDDB_BENCH_SECRET": secret},
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr,
    )
    stack.callback(stop_worker, child)
    ready = directory / "ready"
    deadline = time.monotonic() + 90
    while not ready.exists():
        if child.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"Worker {number} did not start, exit={child.poll()}")
        time.sleep(0.05)
    return json.loads(ready.read_text())


def login(endpoint, tenant, secret):
    conn = http.client.HTTPConnection(endpoint, timeout=15)
    try:
        conn.request("POST", "/auth/browser/login", json.dumps({
            "tenant_id": f"t{tenant}", "username": "reader", "password": secret,
        }), {"Content-Type": "application/json"})
        reply = conn.getresponse()
        if reply.status != 200:
            raise RuntimeError(f"Login returned HTTP {reply.status}")
        return json.load(reply)["access_token"]
    finally:
        conn.close()


def measure_cluster(server, client, counts, warmup, duration, worker_log_dir=None,
                    logins_per_tenant=1):
    secret = secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="redwire-session-") as directory, ExitStack() as stack:
        root = Path(directory)
        workers = []
        for i in range(4):
            log = (stack.enter_context((worker_log_dir / f"{i}.log").open("wb"))
                   if worker_log_dir is not None else None)
            workers.append(start_worker(stack, root, i, server, secret, log))
        for _ in range(logins_per_tenant - 1):
            for i in range(4):
                login(workers[0]["http"], i, secret)
        tokens = [login(workers[0]["http"], i, secret) for i in range(4)]
        records = list((root / "shared/db.rdb.credentials.v1").glob("?" * 64))
        if len(records) != len(tokens):
            raise RuntimeError("Expected one persistent grant record per tenant")
        for record in records:
            grants = json.loads(record.read_bytes())["grants"]
            if sum(key.startswith("r:") for key in grants) != logins_per_tenant:
                raise RuntimeError("Unexpected number of live logins in tenant record")
        runs = []
        for count in counts:
            cfg = {"workers": [w["wire"] for w in workers], "tokens": tokens,
                   "connections": count, "warmup_s": warmup, "measure_s": duration}
            started = time.time()
            proc = subprocess.run([client, "measure"], input=json.dumps(cfg),
                                  capture_output=True, text=True, timeout=duration + warmup + 90)
            if proc.returncode:
                raise RuntimeError(f"Load client exited {proc.returncode}: {proc.stderr}")
            result = json.loads(proc.stdout)
            result["client_started_unix_s"] = started
            result["client_finished_unix_s"] = time.time()
            if sum(result["per_worker"]) != result["queries"] or min(result["per_worker"]) < 1:
                raise RuntimeError("Incomplete worker counts")
            runs.append(result)
        return runs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--before-revision", required=True)
    parser.add_argument("--after-revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--duration", type=int, default=10)
    parser.add_argument("--logins-per-tenant", type=int, default=1)
    args = parser.parse_args()
    if min(args.rounds, args.warmup, args.duration, args.logins_per_tenant) < 1:
        parser.error("Rounds, warmup, duration and logins per tenant must be positive")
    bins = {"before": args.before.resolve(), "after": args.after.resolve()}
    hashes = {k: sha256(v) for k, v in bins.items()}
    if hashes["before"] == hashes["after"]:
        parser.error("Expected distinct release binaries")
    counts = [4, 32]
    report = {
        "started_utc": datetime.now(timezone.utc).isoformat(), "os": platform.platform(),
        "logical_cpus": os.cpu_count(), "arch": platform.machine(),
        "revisions": {"before": args.before_revision, "after": args.after_revision},
        "binary_sha256": hashes, "client_binary": "after", "cargo_profile": "release",
        "query": "SELECT 1", "wire": "TCP loopback, one outstanding query per connection",
        "storage": "Serverless + shared LocalBackend",
        "active_logins_per_tenant": args.logins_per_tenant,
        "workers": 4, "tenants": 4, "connections": counts, "rounds": args.rounds,
        "p95_method": "Nearest rank of client round trips pooled across all sockets within a run",
        "qps_method": "Validated Result frames / wall seconds, including the final in-flight replies",
        "on_query_error": "Abort the run on any I/O, correlation or result error",
        "warmup_s": args.warmup, "measure_s": args.duration, "runs": [],
    }
    for i in range(args.rounds):
        versions = ["before", "after"] if i % 2 == 0 else ["after", "before"]
        for version in versions:
            for run in measure_cluster(bins[version], bins["after"], counts if i % 2 == 0 else counts[::-1],
                                       args.warmup, args.duration, logins_per_tenant=args.logins_per_tenant):
                run.update(round=i + 1, version=version)
                report["runs"].append(run)
                print(f"{i+1} {version} c{run['connections']} {run['qps']:.1f} qps, "
                      f"p95 {run['p95_ms']:.3f} ms", flush=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    summary = {}
    for count in counts:
        group = {}
        for version in bins:
            rows = [r for r in report["runs"] if r["version"] == version and r["connections"] == count]
            group[version] = {k: statistics.median(r[k] for r in rows) for k in ("p95_ms", "qps")}
        group["p95_delta_ms"] = group["after"]["p95_ms"] - group["before"]["p95_ms"]
        for k in ("p95_ms", "qps"):
            group[k + "_delta_pct"] = (group["after"][k] / group["before"][k] - 1) * 100
        summary[str(count)] = group
    report["median_across_rounds"] = summary
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
