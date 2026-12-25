#!/usr/bin/env python3
"""Open folders of old releases that hold one collection of every kind (B-809).

    test-old-folder.py <new red> <empty work folder> [--only v1.51.5]

Each official old release writes a folder, and its own answers to CHECKS are
what the new release must give: after a normal stop, after a kill, after a
second start, after kills during the first start, and read-only.

To cover another old release, add one line to OLD. Linux x86-64 only.
Synthetic data; the network is used only to get the old releases.
"""
import argparse
import atexit
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
import urllib.error
import urllib.request

# Every statement must work on the old release: a kind that is missing here is
# a kind nobody checks.
# Release and the SHA-256 of its red-linux-x86_64-static.
OLD = {
    "v1.51.5": "db1e70dfe5d51bef4428c0e4802db27c4eee0dde40f6bb098fccf4b2a96ca4c1",
    "v1.61.15": "6323d2283983e1be2090329474d577f120b57619670a50a24cbbe33a4aee7098",
}
# The two ways a server stores a database.
STORAGE = {"one file": [], "pages": ["--storage-preset", "primary-replica-dev"]}
RESTART = None
FIXTURE = [
    "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)",
    "INSERT INTO people (id, name, score) VALUES (1, 'Ann', 10), (2, 'Bob', 20), (3, 'Cy', 30)",
    "CREATE INDEX people_score ON people (score)",
    "CREATE VIEW good AS SELECT id FROM people WHERE score >= 20",
    "CREATE COLLECTION ledger KIND blockchain",
    "CREATE DOCUMENT notes",
    'INSERT INTO notes DOCUMENT VALUES ({"title": "a", "n": 1}), ({"title": "b", "n": 2})',
    "CREATE KV settings",
    "KV PUT settings.color = 'red'",
    "CREATE CONFIG app",
    "PUT CONFIG app mode = 'fast'",
    "CREATE GRAPH friends",
    "INSERT INTO friends NODE (label, name) VALUES ('ann', 'Ann'), ('bob', 'Bob')",
    "CREATE VECTOR shapes DIM 2 METRIC cosine",
    "INSERT INTO shapes VECTOR (dense, content) VALUES ([1.0, 0.0], 'one'), ([0.0, 1.0], 'two')",
    "CREATE COLLECTION fast_shapes KIND vector.turbo DIM 2 METRIC cosine",
    "INSERT INTO fast_shapes VECTOR (dense, content) VALUES ([1.0, 0.0], 'one')",
    "CREATE TIMESERIES points",
    "INSERT INTO points (metric, value) VALUES ('cpu', 1), ('cpu', 2)",
    "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    "INSERT INTO cpu (ts, usage) VALUES (3600000000000, 5), (7200000000000, 6)",
    "CREATE METRICS sre RETENTION 30 d DOWNSAMPLE 60s:raw:avg",
    "CREATE QUEUE jobs",
    "QUEUE PUSH jobs 'first'",
    "CREATE QUEUE news FANOUT",
    "CREATE HLL visitors",
    "HLL ADD visitors 'ann' 'bob'",
    "CREATE HLL empty_visitors",
    "CREATE SKETCH hits WIDTH 500 DEPTH 4",
    "SKETCH ADD hits 'home' 7",
    "SKETCH ADD hits 'about' 2",
    "CREATE FILTER seen CAPACITY 1000",
    "FILTER ADD seen 'ann'",
    "CREATE HLL gone",
    "HLL ADD gone 'ann'",
    RESTART,
    # From here on, a killed server leaves the changes only in its log.
    "HLL ADD visitors 'cy'",
    "SKETCH ADD hits 'about' 1",
    "DROP HLL gone",
]
# Old releases refuse a tree in a database of one file.
TREE = "CREATE TREE org IN forest ROOT LABEL company TYPE root MAX_CHILDREN 2"
CHECKS = [
    "SELECT id, name, score FROM people ORDER BY id",
    "SELECT id FROM people WHERE score = 20",
    "SELECT COUNT(*) AS n FROM ledger",
    "SELECT title, n FROM notes ORDER BY n",
    "SELECT key, value FROM settings",
    "GET CONFIG app mode",
    "SELECT label, name FROM friends ORDER BY name",
    "SELECT content FROM shapes ORDER BY content",
    "SELECT content FROM fast_shapes",
    "SELECT metric, value FROM points ORDER BY value",
    "SELECT ts, usage FROM cpu ORDER BY ts",
    "QUEUE LEN jobs",
    "HLL COUNT visitors",
    "HLL COUNT empty_visitors",
    "SELECT CARDINALITY FROM visitors",
    "SKETCH COUNT hits 'home'",
    "SKETCH COUNT hits 'about'",
    "FILTER CHECK seen 'ann'",
    "FILTER CHECK seen 'nobody'",
]
SKETCHES = {"visitors", "empty_visitors", "hits", "seen", "gone"}
RUNNING = []
atexit.register(lambda: [p.kill() for p in RUNNING if p.poll() is None])


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Server:
    """A server without login, or one with a vault if `vault` is a folder for
    its certificate and passwords."""

    def __init__(self, red, folder, *flags, wait=True, vault=None):
        self.port = free_port()
        self.headers = {"content-type": "application/json"}
        self.log = folder.parent / f"{folder.name}-{time.time_ns()}.log"
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("RED_", "REDDB_"))}
        env["RED_BACKUP_ON_SHUTDOWN"] = "0"
        login = ["--no-auth"]
        if vault:
            certificate, password = vault / "certificate", vault / "password"
            if certificate.exists():
                env["REDDB_CERTIFICATE_FILE"] = env["RED_CERTIFICATE_FILE"] = str(certificate)
            login = ["--vault", "true", "--bootstrap-preset", "cloud",
                     "--cloud-head-admin", "head",
                     "--cloud-head-admin-password-file", str(password),
                     "--customer-admin", "customer",
                     "--customer-admin-password-file", str(password),
                     "--bootstrap-cert-out", str(certificate)]
        with self.log.open("wb") as log:
            self.process = subprocess.Popen(
                [str(red), "server", "--path", str(folder / "data.rdb"), *login,
                 "--no-log-file", "--http-bind", f"127.0.0.1:{self.port}",
                 "--grpc-bind", "127.0.0.1:0", "--wire-bind", "127.0.0.1:0", *flags],
                env=env, stdout=log, stderr=log)
        RUNNING.append(self.process)
        self.ready = wait and self.wait_ready()
        if vault and self.ready:
            session = self.post("/auth/login", {
                "username": "customer", "password": password.read_text()})
            self.headers["authorization"] = f"Bearer {session['token']}"

    def wait_ready(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and self.process.poll() is None:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/health/ready",
                                            timeout=1) as reply:
                    if reply.status == 200:
                        return True
            except (OSError, urllib.error.URLError):
                time.sleep(0.05)
        return False

    def tail(self):
        return self.log.read_text(errors="replace")[-1500:]

    def post(self, path, body):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", json.dumps(body).encode(), self.headers)
        try:
            with urllib.request.urlopen(request, timeout=30) as reply:
                return json.load(reply)
        except urllib.error.HTTPError as error:
            raise AssertionError(f"{path}: {error.code} {error.read()[:400]!r}") from None

    def query(self, sql):
        try:
            body = self.post("/query", {"query": sql})
        except AssertionError as error:
            raise AssertionError(f"{sql}: {error}") from None
        assert body.get("ok", True), f"{sql}: {body}"
        return [record.get("values", {}) for record in body["result"]["records"]]

    def stop(self, kill=False):
        if self.process.poll() is None:
            self.process.kill() if kill else self.process.terminate()
        return self.process.wait(timeout=60)


def answers(server, checks):
    return {sql: server.query(sql) for sql in checks}


def compare(name, expected, server):
    assert server.ready, f"{name}: no start\n{server.tail()}"
    found = answers(server, expected)
    wrong = {sql: (expected[sql], found[sql]) for sql in expected if expected[sql] != found[sql]}
    assert not wrong, f"{name}: " + "".join(
        f"\n  {sql}\n    old {old}\n    new {new}" for sql, (old, new) in wrong.items())
    print("ok", name, flush=True)


def data_files(folder):
    return {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in folder.glob("data.rdb*") if path.is_file() and path.suffix != ".warmup"}


def download(release):
    url = f"https://github.com/reddb-io/reddb/releases/download/{release}/red-linux-x86_64-static"
    with urllib.request.urlopen(url, timeout=300) as reply:
        binary = reply.read()
    assert hashlib.sha256(binary).hexdigest() == OLD[release], f"{release}: other SHA-256"
    return binary


def write_fixture(red, folder, flags, kill):
    folder.mkdir()
    server = Server(red, folder, *flags)
    assert server.ready, server.tail()
    failed = []
    checks = list(CHECKS)
    for sql in FIXTURE + CHECKS:
        if sql is RESTART:
            server.stop()
            server = Server(red, folder, *flags)
            assert server.ready, server.tail()
            continue
        try:
            server.query(sql)
        except AssertionError as error:
            failed.append(str(error))
    assert not failed, "the old release refuses:\n  " + "\n  ".join(failed)
    try:
        server.query(TREE)
        checks.append("SELECT label FROM forest")
    except AssertionError as error:
        print("no tree in this folder:", error)
    server.stop(kill)
    # What the old release itself still knows after such a stop.
    probe = folder.parent / f"{folder.name}-probe"
    shutil.copytree(folder, probe)
    server = Server(red, probe, *flags)
    assert server.ready, server.tail()
    expected = answers(server, checks)
    server.stop()
    for sql in ("HLL COUNT visitors", "SKETCH COUNT hits 'about'"):
        print(f"{folder.name}: {sql}: {expected[sql]}")
    return expected


def check_moved(name, server):
    """The old collections are gone, and the sketches still count."""
    collections = {row["name"] for row in server.query("SHOW COLLECTIONS")}
    assert not collections & SKETCHES, f"{name}: still a collection: {collections & SKETCHES}"
    listed = {row["name"] for row in server.query("SELECT name FROM red.sketches")}
    assert listed == SKETCHES - {"gone"}, f"{name}: red.sketches has {listed}"


def check_upgrade(new, source, flags, expected, work, label):
    def copy(name):
        folder = work / f"{source.name}-{name}"
        shutil.copytree(source, folder)
        return folder

    folder = copy("start")
    started = time.monotonic()
    server = Server(new, folder, *flags)
    first_start = time.monotonic() - started
    compare(f"{label}: first start", expected, server)
    check_moved(label, server)
    server.stop()
    server = Server(new, folder, *flags)
    compare(f"{label}: second start", expected, server)
    check_moved(label, server)
    for sql in ("HLL ADD visitors 'dee'", "SKETCH ADD hits 'home' 1", "FILTER ADD seen 'dee'"):
        server.query(sql)
    more = answers(server, expected)
    for sql in ("HLL COUNT visitors", "SKETCH COUNT hits 'home'"):
        old, new_count = (next(iter(rows[sql][0].values())) for rows in (expected, more))
        assert new_count == old + 1, f"{label}: {sql}: {old} -> {new_count}"
    server.stop()
    print("ok", f"{label}: new values are added to the old ones", flush=True)

    folder = copy("read-only")
    before = data_files(folder)
    server = Server(new, folder, *flags, "--read-only")
    compare(f"{label}: read-only", expected, server)
    server.stop()
    assert data_files(folder) == before, f"{label}: a read-only start changed the data"

    for part in (0.2, 0.4, 0.6, 0.8, 0.95):
        folder = copy(f"kill-{part}")
        server = Server(new, folder, *flags, wait=False)
        time.sleep(first_start * part)
        server.stop(kill=True)
        server = Server(new, folder, *flags)
        compare(f"{label}: killed after {part:.0%} of the first start", expected, server)
        check_moved(label, server)
        server.stop()


def check_vault(old, new, work, release):
    """A first boot with a vault and the cloud preset, and one small HLL."""
    folder, vault = work / f"{release}-vault", work / f"{release}-vault-secrets"
    folder.mkdir()
    vault.mkdir()
    (vault / "password").write_text("Synthetic-only-2026")
    for name, red in (("old release", old), ("first start", new), ("second start", new)):
        server = Server(red, folder, vault=vault)
        assert server.ready, f"{release}, vault, {name}: no start\n{server.tail()}"
        if red is old:
            server.query("CREATE HLL visitors PRECISION 6")
            server.query("HLL ADD visitors 'ava' 'leo' 'ava'")
        count, info = server.query("HLL COUNT visitors"), server.query("HLL INFO visitors")
        assert count == [{"count": 2}], f"{release}, vault, {name}: {count}"
        assert info[0].get("precision") == 6, f"{release}, vault, {name}: {info}"
        assert server.stop() == 0, server.tail()
        print("ok", f"{release}, vault: {name}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("new", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("--only", choices=OLD, help="test one old release")
    args = parser.parse_args()
    args.work.mkdir(parents=True)
    new = args.new.resolve()
    failures = []
    for release in [args.only] if args.only else OLD:
        old = args.work / f"red-{release}"
        old.write_bytes(download(release))
        old.chmod(0o755)
        try:
            check_vault(old.resolve(), new, args.work, release)
        except AssertionError as error:
            print("FAIL", release, "vault", error, flush=True)
            failures.append(f"{release}, vault")
        for storage, flags in STORAGE.items():
            for stop in ("stopped", "killed"):
                label = f"{release}, {storage}, {stop}"
                source = args.work / label.replace(", ", "-").replace(" ", "-")
                try:
                    expected = write_fixture(old.resolve(), source, flags, stop == "killed")
                    check_upgrade(new, source, flags, expected, args.work, label)
                except AssertionError as error:
                    print("FAIL", label, error, flush=True)
                    failures.append(label)
    raise SystemExit(f"failed: {'; '.join(failures)}" if failures else 0)


if __name__ == "__main__":
    main()
