import argparse
import http.client
import json
import os
import secrets
import select
import socket
import socketserver
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, suppress
from pathlib import Path

from blake3 import blake3
import psutil

from owner_journal import Journal


HOST = "127.0.0.1"
NODES = ("node-1", "node-2", "node-3")
TABLE = "owner_probe"


class ServerError(RuntimeError):
    def __init__(self, node, status, reply):
        super().__init__(node, status, reply)
        self.code = reply.get("code")
        self.status = status


def require(condition, *details):
    if not condition:
        raise AssertionError(details)


def wait(reason, probe, seconds=40):
    end = time.monotonic() + seconds
    error = None
    while time.monotonic() < end:
        try:
            value = probe()
            if value:
                return value
        except (OSError, http.client.HTTPException, RuntimeError) as exc:
            error = exc
        time.sleep(0.1)
    raise TimeoutError(reason) from error


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        gate = self.server
        with gate.lock:
            if gate.blocked or gate.excluded(self.client_address):
                return
            gate.connections[self.request] = self.client_address
        try:
            with socket.create_connection((HOST, gate.upstream), timeout=2) as upstream:
                upstream.settimeout(None)
                pair = [self.request, upstream]
                while True:
                    for source in select.select(pair, [], [])[0]:
                        chunk = source.recv(65536)
                        if not chunk:
                            return
                        if not gate.flow.wait(timeout=12):
                            raise RuntimeError("relay was never resumed")
                        if self.request.fileno() == -1:
                            return
                        (upstream if source is self.request else self.request).sendall(chunk)
        except (OSError, ValueError):
            return
        finally:
            with gate.lock:
                del gate.connections[self.request]


class Relay(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, upstream):
        super().__init__((HOST, 0), Forward)
        self.upstream = upstream
        self.lock = threading.Lock()
        self.connections = {}
        self.failure = None
        self.blocked = False
        self.isolated = None
        self.flow = threading.Event()
        self.flow.set()
        threading.Thread(target=self.serve_forever, args=(0.05,), daemon=True).start()

    def handle_error(self, request, client_address):
        self.failure = client_address
        super().handle_error(request, client_address)

    def excluded(self, address):
        if self.isolated is None:
            return False
        process = psutil.Process(self.isolated)
        tcp = getattr(process, "net_connections", None) or process.connections
        return any(c.laddr == address and c.raddr == self.server_address for c in tcp(kind="tcp"))

    def cut(self, isolated=None):
        with self.lock:
            self.blocked = isolated is None
            self.isolated = isolated
            for stream, address in self.connections.items():
                if self.blocked or self.excluded(address):
                    with suppress(OSError):
                        stream.shutdown(socket.SHUT_RDWR)
                    stream.close()
            self.flow.set()

    def heal(self):
        with self.lock:
            self.blocked = False
            self.isolated = None
            self.flow.set()

    def close(self):
        self.cut()
        self.shutdown()
        self.server_close()
        require(self.failure is None, "relay handler failed", self.failure)


def port(stack):
    listener = stack.enter_context(socket.socket())
    listener.bind((HOST, 0))
    return listener.getsockname()[1]


def keys(span, count):
    matches = []
    for key in range(1, 10000):
        slot = int.from_bytes(blake3(str(key).encode()).digest(length=8), "big") % 16384
        if span["slot_start"] <= slot < span["slot_end"]:
            matches.append(key)
        if len(matches) == count:
            return matches
    raise AssertionError(("no keys", span))


class Cluster:
    def __init__(self, binary, root, stack):
        self.binary = binary
        self.root = root
        self.journal = Journal(root / "client.jsonl")
        self.children = {}
        self.relays = {}
        with ExitStack() as ports:
            self.ports = {n: (port(ports), port(ports), port(ports)) for n in NODES}
            for n, (_, grpc, _) in self.ports.items():
                self.relays[n] = Relay(grpc)
                stack.callback(self.relays[n].close)
        self.peers = ",".join(
            f"{n}=grpc=http://{HOST}:{self.relays[n].server_address[1]};"
            f"http=http://{HOST}:{h};redwire={HOST}:{w}"
            for n, (h, _, w) in self.ports.items()
        )
        self.secret = secrets.token_hex(32)
        for n in NODES:
            stack.callback(self.stop, n)

    def start(self, n, standalone=False):
        require(n not in self.children, n)
        directory = self.root / n
        directory.mkdir(exist_ok=True)
        http, grpc, wire = self.ports[n]
        env = {k: v for k, v in os.environ.items() if not k.startswith("REDDB_")}
        env.update(REDDB_AUTH="false", REDDB_REQUIRE_AUTH="false", REDDB_VAULT="false",
                   REDDB_BOOTSTRAP_PRESET="simple")
        role = "standalone" if standalone else "cluster-member"
        args = [self.binary, "server", "--no-auth", "--role", role, "--workers", "2",
                "--path", directory / "data.rdb", "--grpc-bind", f"{HOST}:{grpc}",
                "--http-bind", f"{HOST}:{http}", "--wire-bind", f"{HOST}:{wire}"]
        if standalone:
            args.extend(["--storage-preset", "cluster"])
        else:
            env.update(REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID="owner-loss",
                       REDDB_CLUSTER_REPLICATION_FACTOR="3", REDDB_CLUSTER_COMMIT_POLICY="quorum",
                       REDDB_CLUSTER_RANGES_PER_COLLECTION="3", REDDB_CLUSTER_PEERS=self.peers,
                       REDDB_NODE_ID=n, REDDB_CLUSTER_VOTERS=",".join(NODES),
                       REDDB_GRPC_ADVERTISE_ADDR=f"http://{HOST}:{self.relays[n].server_address[1]}",
                       REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c",
                       REDDB_CLUSTER_FAILOVER_MS="1250", REDDB_SUPERVISOR_HEARTBEAT_MS="120",
                       REDDB_SUPERVISOR_LEASE_WINDOW_MS="1100",
                       REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS="800",
                       REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS="1300",
                       REDDB_SUPERVISOR_SHARED_SECRET=self.secret)
        with (self.root / f"{n}.log").open("ab") as log:
            self.children[n] = subprocess.Popen(args, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                                                stdout=log, stderr=log)
        self.journal.event("start", node=n, mode=role, pid=self.children[n].pid)

    def stop(self, n, *, require_alive=False):
        child = self.children.get(n)
        if require_alive:
            require(child is not None and child.poll() is None, "process exited before fault", n)
        if child is not None:
            if child.poll() is None:
                child.kill()
            code = child.wait(timeout=40)
            del self.children[n]
            self.journal.event("stop", node=n, exit=code)

    def request(self, n, path, sql=None):
        require(self.children[n].poll() is None, "process exited", n, self.root)
        con = http.client.HTTPConnection(HOST, self.ports[n][0], timeout=10 if sql else 2)
        try:
            body = json.dumps(dict(query=sql)) if sql else None
            con.request("POST" if sql else "GET", path, body, {"Content-Type": "application/json"})
            response = con.getresponse()
            data = response.read()
            if response.status != 200:
                raise ServerError(n, response.status, json.loads(data))
            reply = json.loads(data)
            if sql and (reply.get("error") or reply.get("ok") is False or "result" not in reply):
                raise ServerError(n, response.status, reply)
            return reply
        finally:
            con.close()

    def sql(self, n, query):
        return self.request(n, "/query", query)

    def topology(self, n):
        state = self.request(n, f"/cluster/topology?collection={TABLE}")
        require(state["node_id"] == n and state["cluster_id"] == "owner-loss", n, state)
        state["ranges"] = {r["range_id"]: r for r in state["ranges"] if r["collection"] == TABLE}
        return state

    def agreed(self, members=NODES, copies=False, initial=False):
        views = [self.topology(n) for n in members]
        first = views[0]
        if first["supervisor_leader_id"] not in members:
            return None
        for view in views:
            if not view["admitted"] or not view["lease_valid"]:
                return None
            if any(view[k] != first[k] for k in ("supervisor_leader_id", "supervisor_term")):
                return None
            if initial:
                continue
            if len(view["ranges"]) != 3 or view["ranges"].keys() != first["ranges"].keys():
                return None
            for rid, span in view["ranges"].items():
                base = first["ranges"][rid]
                if span["owner_id"] not in members or any(
                    span[k] != base[k] for k in ("owner_id", "ownership_epoch", "slot_start", "slot_end")
                ):
                    return None
                if copies:
                    if {span["owner_id"], *span["hot_mirror_replicas"]} != set(NODES):
                        return None
                    mark = span["local_applied_lsn"]
                    if mark is None or mark != base["local_applied_lsn"]:
                        return None
        return first

    def converge(self):
        state = wait("RF3 convergence", lambda: self.agreed(copies=True))
        self.journal.event("converged", ranges=state["ranges"])
        return state

    @staticmethod
    def insert(key):
        return (f"INSERT INTO {TABLE} (id,payload) VALUES ({key},'sample-{key}') "
                "ON CONFLICT (id) DO NOTHING")

    def write(self, n, key, *, retry=False, expected_error=None):
        value = f"sample-{key}"
        try:
            reply = self.sql(n, self.insert(key))
        except ServerError as error:
            outcome = "rejected" if error.code == "cluster_unavailable" else "uncertain"
            self.journal.record(key, value, outcome, node=n, error=str(error))
            if not expected_error or (error.status, error.code) != expected_error:
                raise
            return
        except (OSError, http.client.HTTPException, ValueError) as error:
            self.journal.record(key, value, "uncertain", node=n, error=str(error))
            raise
        self.journal.record(key, value, "ack", node=n, replay=retry)
        require(not expected_error, "isolated node confirmed a write", n, key, reply)
        require(reply.get("affected_rows", 0) == (0 if retry else 1), key, reply)

    def lost_reply(self, owner, span, key):
        rid = span["range_id"]
        before = int(self.topology(owner)["ranges"][rid]["local_applied_lsn"])
        con = http.client.HTTPConnection(HOST, self.ports[owner][0], timeout=10)
        try:
            con.request("POST", "/query", json.dumps(dict(query=self.insert(key))),
                        {"Content-Type": "application/json"})

            def replicated():
                state = self.agreed(copies=True)
                return state and int(state["ranges"][rid]["local_applied_lsn"]) > before

            wait("write replicated before dropping response", replicated)
        finally:
            con.close()
        self.journal.record(key, f"sample-{key}", "uncertain", node=owner, fault="reply lost")
        self.write(owner, key, retry=True)

    def read(self, n, suffix=""):
        reply = self.sql(n, f"SELECT id,payload FROM {TABLE}{suffix}")
        return [(r["values"]["id"], r["values"]["payload"]) for r in reply["result"]["records"]]

    def verify(self, members):
        for n in members:
            rows = self.read(n)
            uncertain = self.journal.check(rows)
            for key in self.journal.operations:
                require(self.read(n, f" WHERE id={key}") == [r for r in rows if r[0] == key],
                        "point/scan mismatch", n, key)
            self.journal.event("verified", node=n, rows=rows, uncertain=uncertain)

    def bootstrap(self):
        for n in NODES:
            self.start(n)
        wait("election", lambda: self.agreed(initial=True))
        self.sql(NODES[0], f"CREATE TABLE {TABLE} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)")
        state = self.converge()
        by_owner = {r["owner_id"]: r for r in state["ranges"].values()}
        require(set(by_owner) == set(NODES), by_owner)
        for n, span in by_owner.items():
            self.write(n, keys(span, 1)[0])
        self.converge()
        self.verify(NODES)
        return by_owner

    def audit(self):
        for n in NODES:
            self.stop(n)
        for n in NODES:
            self.start(n)
        self.converge()
        self.verify(NODES)
        for n in NODES:
            self.stop(n)
        for n in NODES:
            self.start(n, standalone=True)
            wait("standalone", lambda: self.request(n, "/health/ready"))
            self.verify([n])
            self.stop(n)


def owner_loss(cluster, blank):
    layout = cluster.bootstrap()
    owner, fast, slow = NODES
    span = layout[owner]
    rid = span["range_id"]
    _, key, next_key, lost = keys(span, 4)
    cluster.lost_reply(owner, span, lost)
    before = cluster.topology(slow)["ranges"][rid]["local_applied_lsn"]
    cluster.relays[slow].cut()
    cluster.write(owner, key)
    cluster.stop(owner, require_alive=True)
    marks = {n: cluster.topology(n)["ranges"][rid]["local_applied_lsn"] for n in (fast, slow)}
    cluster.journal.event("owner lost", owner=owner, rid=rid, marks=marks)
    require(marks[slow] == before and int(marks[fast]) > int(before), "fault missed", marks, before)
    cluster.relays[fast].cut()
    wait("isolated stale copy lost its lease", lambda: not cluster.topology(slow)["lease_valid"])
    try:
        rows = cluster.read(slow, f" WHERE id={key}")
    except ServerError as error:
        require((error.status, error.code) == (503, "cluster_unavailable"), error)
        cluster.journal.event("unavailable", error=str(error))
    else:
        raise AssertionError(("uncovered read succeeded", rows))
    cluster.relays[fast].heal()
    cluster.relays[slow].heal()
    survivors = (slow, fast)

    def promoted():
        state = cluster.agreed(survivors)
        if state:
            current = state["ranges"][rid]
            if current["ownership_epoch"] > span["ownership_epoch"]:
                return current

    current = wait("promotion", promoted)
    cluster.journal.event("promoted", span=current)
    cluster.verify(survivors)
    cluster.write(current["owner_id"], next_key)
    cluster.write(fast, keys(layout[fast], 2)[1])
    cluster.verify(survivors)
    if blank:
        (cluster.root / owner).rename(cluster.root / "old-disk")
    cluster.start(owner)
    cluster.converge()
    cluster.verify(NODES)
    cluster.audit()


def partition(cluster):
    layout = cluster.bootstrap()
    owner = cluster.topology(NODES[0])["supervisor_leader_id"]
    pair = [n for n in NODES if n != owner]
    span = layout[owner]
    rid = span["range_id"]
    _, pending, stale, good = keys(span, 4)
    before = int(cluster.topology(owner)["ranges"][rid]["local_applied_lsn"])
    for n in pair:
        cluster.relays[n].flow.clear()
    with ThreadPoolExecutor(max_workers=1) as executor:
        flight = executor.submit(cluster.write, owner, pending, expected_error=(504, "commit_uncertain"))

        def in_flight():
            mark = cluster.topology(owner)["ranges"][rid]["local_applied_lsn"]
            return mark is not None and int(mark) > before and not flight.done()

        try:
            wait("owner applied in-flight write", in_flight, seconds=4)
            cluster.journal.event("partition", owner=owner, key=pending)
            cluster.relays[owner].cut()
            for n in pair:
                cluster.relays[n].cut(cluster.children[owner].pid)
        finally:
            for n in pair:
                cluster.relays[n].flow.set()
        flight.result(timeout=12)

    def fenced():
        state = cluster.agreed(pair)
        if state and not cluster.topology(owner)["lease_valid"]:
            current = state["ranges"][rid]
            if current["ownership_epoch"] > span["ownership_epoch"]:
                return current

    current = wait("majority took ownership and former owner lost its lease", fenced)
    cluster.journal.event("fenced", span=current)
    cluster.write(owner, stale, expected_error=(503, "cluster_unavailable"))
    cluster.write(current["owner_id"], good)
    cluster.verify(pair)
    for gate in cluster.relays.values():
        gate.heal()
    cluster.converge()
    cluster.verify(NODES)
    cluster.audit()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    cases = ("old", "blank", "partition")
    parser.add_argument("--case", choices=cases)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    args.output.mkdir(parents=True)
    for case in [args.case] if args.case else cases:
        root = args.output.resolve() / case
        root.mkdir()
        with ExitStack() as stack:
            cluster = Cluster(binary, root, stack)
            if case == "partition":
                partition(cluster)
            else:
                owner_loss(cluster, case == "blank")
        print("passed", root, flush=True)


if __name__ == "__main__":
    main()
