#!/usr/bin/env python3
"""Trace standalone and static primary/replica recovery using real HTTP requests.

Run with --binary path/to/red --output fresh-directory. The test sends SIGKILL
(TerminateProcess on Windows) to its own processes. This simulates process loss,
not power loss. The 504 while the only replica is down is an expected negative
control. No automatic promotion, supervisor or storage service is configured.
"""
import argparse
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import time

cli = argparse.ArgumentParser(description=__doc__)
cli.add_argument("--binary", type=Path, required=True)
cli.add_argument("--output", type=Path, required=True)
args = cli.parse_args()
binary = str(args.binary.resolve(strict=True))
root = args.output.resolve()
root.mkdir(parents=True)
start = time.monotonic()
failures = []


def event(action, **fields):
    line = json.dumps(dict(ms=round((time.monotonic() - start) * 1000, 2), action=action, **fields))
    with (root / "events.jsonl").open("a", encoding="utf8") as f:
        print(line, file=f)
    print(line, flush=True)


def expect(ok, reason):
    if not ok:
        failures.append(reason)
        event("failed", reason=reason)


def ports():
    with socket.socket() as a, socket.socket() as b:
        for s in (a, b):
            s.bind(("127.0.0.1", 0))
        return a.getsockname()[1], b.getsockname()[1]


class Node:
    def __init__(self, role):
        self.role = role
        self.http, self.grpc = ports()
        self.process = None
        self.boot = 0

    def call(self, path, sql=None, **kwargs):
        con = http.client.HTTPConnection("127.0.0.1", self.http, timeout=15)
        try:
            payload = None if sql is None else json.dumps(dict(query=sql, **kwargs))
            con.request("GET" if payload is None else "POST", path, payload,
                        {"Content-Type": "application/json"})
            res = con.getresponse()
            raw = res.read().decode()
            try:
                return res.status, json.loads(raw)
            except ValueError:
                return res.status, raw[:240]
        finally:
            con.close()

    def launch(self, primary=None):
        if self.process is not None:
            raise RuntimeError("Node is already running")
        self.boot += 1
        cmd = [binary, "replica" if primary else "server",
               "--path", str(root / (self.role + ".rdb")), "--grpc", "--http",
               "--http-bind", f"127.0.0.1:{self.http}", "--grpc-bind", f"127.0.0.1:{self.grpc}",
               "--wire-bind", "127.0.0.1:0", "--no-auth"]
        if primary:
            cmd += ["--primary-addr", f"http://127.0.0.1:{primary.grpc}"]
        else:
            cmd += ["--role", self.role]
        if self.role != "standalone":
            cmd += ["--storage-preset", "primary-replica-dev"]
        env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
        env.update(RED_PRIMARY_COMMIT_POLICY="local", RED_REPLICATION_ACK_TIMEOUT_MS="1200")
        with (root / f"{self.role}-{self.boot}.log").open("wb") as log:
            self.process = subprocess.Popen(cmd, env=env, cwd=root, stdin=subprocess.DEVNULL,
                                            stdout=log, stderr=log)
        event("start", node=self.role, pid=self.process.pid, boot=self.boot)
        limit = time.monotonic() + 40
        while time.monotonic() < limit:
            if self.process.poll() is not None:
                raise RuntimeError(f"{self.role} exited during startup, check logs")
            try:
                if self.call("/health/live")[0] == 200:
                    event("live", node=self.role)
                    return
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(.05)
        raise TimeoutError(self.role)

    def kill(self):
        if self.process is None:
            return
        p, self.process = self.process, None
        if p.poll() is not None:
            expect(False, f"{self.role} exited unexpectedly")
            return
        p.kill()
        event("killed", node=self.role, pid=p.pid, exit=p.wait(timeout=15))

    def snapshot(self, step):
        status = {path: self.call(path)[0] for path in
                  ("/health/ready", "/ready/query", "/ready/write", "/ready/serverless/write")}
        if self.role != "standalone":
            code, doc = self.call("/replication/status")
            expect(code == 200 and doc.get("role") == self.role, f"{self.role} role at {step}")
            (root / f"{self.role}-{step}.json").write_text(json.dumps(doc, indent=2))
            status["role"] = doc.get("role")
            status["state"] = doc.get("state")
            status["applied_lsn"] = doc.get("last_applied_lsn")
        event("probes", node=self.role, step=step, status=status)
        if self.role == "replica":
            expect(status["/ready/serverless/write"] == 503, f"serverless write at {step}")
        expect(status["/ready/write"] == (503 if self.role == "replica" else 200),
               f"{self.role} write readiness at {step}")

    def insert(self, key, expected=200, **options):
        code, doc = self.call("/query", f"INSERT INTO probe (id,name) VALUES ({key},'v{key}')",
                              **options)
        event("insert", node=self.role, key=key, code=code, options=options,
              error=doc.get("code") or doc.get("error"))
        if code != expected:
            raise AssertionError((self.role, key, code, expected, doc))
        if expected == 200 and doc.get("affected_rows") != 1:
            raise AssertionError(("unexpected write count", doc))
        if expected == 504 and doc.get("code") != "commit_uncertain":
            raise AssertionError(("unexpected timeout", doc))

    def verify(self, *keys):
        deadline = time.monotonic() + 25
        expected = [(k, f"v{k}") for k in keys]
        while True:
            code, result = self.call("/query", "SELECT id,name FROM probe ORDER BY id")
            if code == 200 and "result" in result:
                rows = [r["values"] for r in result["result"]["records"]]
                actual = [(int(r["id"]), r["name"]) for r in rows]
                if actual == expected:
                    event("verified", node=self.role, keys=keys)
                    return
            if self.role != "replica" or time.monotonic() >= deadline:
                raise AssertionError((self.role, expected, code, str(result)[:450]))
            time.sleep(.1)


def initialize(node):
    node.launch()
    code, result = node.call("/query", "CREATE TABLE probe (id BIGINT PRIMARY KEY, name TEXT)")
    if code != 200:
        raise AssertionError(result)
    node.insert(1)


single = Node("standalone")
try:
    initialize(single)
    single.kill()
    single.launch()
    single.verify(1)
    single.snapshot("reopened")
    single.insert(2)
    single.kill()
    single.launch()
    single.verify(1, 2)
finally:
    single.kill()

p = Node("primary")
r = None
try:
    initialize(p)
    r = Node("replica")
    r.launch(p)
    r.verify(1)
    p.snapshot("paired")
    r.snapshot("paired")
    r.kill()
    p.insert(2)
    p.verify(1, 2)
    # A failed replica wait does not roll back the durable local insertion.
    p.insert(5, expected=504, commit_policy="ack_n=1")
    p.verify(1, 2, 5)
    r.launch(p)
    r.verify(1, 2, 5)
    r.snapshot("caught-up")
    p.insert(3, commit_policy="ack_n=1")
    r.verify(1, 2, 3, 5)
    p.kill()
    # Distinguish observing the disconnect from checking the immediate read-only gate.
    deadline = time.monotonic() + 20
    while r.call("/replication/status")[1].get("state") != "connecting":
        if time.monotonic() >= deadline:
            raise TimeoutError("Replica did not report loss of primary")
        time.sleep(.1)
    r.snapshot("without-primary")
    r.insert(99, expected=403)
    r.verify(1, 2, 3, 5)
    p.launch()
    p.verify(1, 2, 3, 5)
    p.snapshot("returned")
    p.insert(4)
    p.verify(1, 2, 3, 4, 5)
    r.verify(1, 2, 3, 4, 5)
    r.snapshot("rejoined")
finally:
    try:
        if r is not None:
            r.kill()
    finally:
        p.kill()
event("done", failures=failures)
if failures:
    raise SystemExit(1)
