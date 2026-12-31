from contextlib import ExitStack
from dataclasses import dataclass, field
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import time
from harness.client import HOST, ServerError, http_request, keys, port, require, wait
from harness.journal import Journal
from harness.relay import Relay
NODES = ("node-1", "node-2", "node-3")
TABLE = "owner_probe"


class ProcessPauseUnsupportedError(NotImplementedError):
    """Raised when POSIX SIGSTOP/SIGCONT process pause is unavailable on this OS."""


def supports_process_pause():
    """Return True when the current platform supports SIGSTOP/SIGCONT signaling."""
    return hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")
@dataclass(frozen=True)
class NodeSpec:
    """Optional per-node configuration for multi-region / witness topologies."""
    node_id: str
    failure_domain: str | None = None
    region: str | None = None
    is_witness: bool = False
    extra_env: dict[str, str] = field(default_factory=dict)
def _default_failure_domain(index):
    return chr(ord("a") + index) if index < 26 else f"fd-{index}"
class Cluster:
    def __init__(
        self,
        binary,
        root,
        stack,
        *,
        nodes=NODES,
        cluster_id="owner-loss",
        table=TABLE,
        replication_factor=None,
        commit_policy="quorum",
        ranges_per_collection=3,
        voters=None,
        failure_domains=None,
        regions=None,
        witnesses=(),
        extra_env=None,
        node_env=None,
        node_binaries=None,
        failover_ms=1250,
        heartbeat_ms=120,
        lease_window_ms=1100,
        lease_safety_margin_ms=800,
        election_timeout_ms=1300,
        workers=2,
        relay_kwargs=None,
    ):
        self.binary = Path(binary)
        self.root = Path(root)
        self.cluster_id = cluster_id
        self.table = table
        self.commit_policy = commit_policy
        self.ranges_per_collection = int(ranges_per_collection)
        self.failover_ms = int(failover_ms)
        self.heartbeat_ms = int(heartbeat_ms)
        self.lease_window_ms = int(lease_window_ms)
        self.lease_safety_margin_ms = int(lease_safety_margin_ms)
        self.election_timeout_ms = int(election_timeout_ms)
        self.workers = int(workers)
        self.extra_env = dict(extra_env or {})
        normalized_nodes = []
        spec_domains = {}
        spec_regions = {}
        spec_witnesses = set(witnesses)
        spec_node_env = {k: dict(v) for k, v in (node_env or {}).items()}
        for idx, item in enumerate(nodes):
            if isinstance(item, NodeSpec):
                nid = item.node_id
                normalized_nodes.append(nid)
                if item.failure_domain is not None:
                    spec_domains[nid] = item.failure_domain
                if item.region is not None:
                    spec_regions[nid] = item.region
                if item.is_witness:
                    spec_witnesses.add(nid)
                if item.extra_env:
                    spec_node_env.setdefault(nid, {}).update(item.extra_env)
            else:
                normalized_nodes.append(str(item))
        require(len(normalized_nodes) > 0, "cluster requires at least one node")
        self.nodes = tuple(normalized_nodes)
        self.witnesses = frozenset(spec_witnesses)
        self.data_nodes = tuple(n for n in self.nodes if n not in self.witnesses)
        self.voters = tuple(voters) if voters is not None else self.nodes
        self.replication_factor = (
            int(replication_factor)
            if replication_factor is not None
            else len(self.data_nodes)
        )
        if isinstance(failure_domains, str):
            self.failure_domains_env = failure_domains
            self.failure_domains = dict(
                entry.split("=", 1) for entry in failure_domains.split(",") if "=" in entry
            )
        else:
            merged_domains = {}
            for idx, nid in enumerate(self.nodes):
                if failure_domains and nid in failure_domains:
                    merged_domains[nid] = failure_domains[nid]
                elif nid in spec_domains:
                    merged_domains[nid] = spec_domains[nid]
                else:
                    merged_domains[nid] = _default_failure_domain(idx)
            self.failure_domains = merged_domains
            self.failure_domains_env = ",".join(
                f"{nid}={self.failure_domains[nid]}" for nid in self.nodes
            )
        merged_regions = dict(spec_regions)
        if regions:
            merged_regions.update(regions)
        self.regions = merged_regions
        self.node_env = spec_node_env
        self.node_binaries = {str(k): Path(v) for k, v in (node_binaries or {}).items()}
        unknown_binary_nodes = sorted(set(self.node_binaries) - set(self.nodes))
        require(
            not unknown_binary_nodes,
            "unknown node(s) in node_binaries",
            unknown_binary_nodes,
        )
        self.journal = Journal(self.root / "client.jsonl")
        self.children = {}
        self.paused_nodes = set()
        self.relays = {}
        with ExitStack() as ports:
            self.ports = {n: (port(ports), port(ports), port(ports)) for n in self.nodes}
            for n, (_, grpc, _) in self.ports.items():
                kwargs = self._relay_kwargs_for(n, relay_kwargs)
                self.relays[n] = Relay(grpc, **kwargs)
                stack.callback(self.relays[n].close)
        self.peers = ",".join(
            f"{n}=grpc=http://{HOST}:{self.relays[n].server_address[1]};"
            f"http=http://{HOST}:{h};redwire={HOST}:{w}"
            for n, (h, _, w) in self.ports.items()
        )
        self.secret = secrets.token_hex(32)
        for n in self.nodes:
            stack.callback(self.stop, n)
        stack.callback(self.resume_all_paused)
    @staticmethod
    def _relay_kwargs_for(node, relay_kwargs):
        if not relay_kwargs:
            return {}
        if node in relay_kwargs and isinstance(relay_kwargs[node], dict):
            return dict(relay_kwargs[node])
        if all(not isinstance(v, dict) for v in relay_kwargs.values()):
            return dict(relay_kwargs)
        return {}
    def binary_for(self, node_id):
        require(node_id in self.nodes, "unknown node", node_id)
        return self.node_binaries.get(node_id, self.binary)
    def set_node_binary(self, node_id, binary):
        require(node_id in self.nodes, "unknown node", node_id)
        if binary is None:
            self.node_binaries.pop(node_id, None)
        else:
            self.node_binaries[node_id] = Path(binary)
    def topology_metadata(self):
        meta = {
            "cluster_id": self.cluster_id,
            "nodes": list(self.nodes),
            "data_nodes": list(self.data_nodes),
            "voters": list(self.voters),
            "witnesses": sorted(self.witnesses),
            "replication_factor": self.replication_factor,
            "ranges_per_collection": self.ranges_per_collection,
            "failure_domains": dict(self.failure_domains),
            "regions": dict(self.regions),
        }
        if self.node_binaries:
            meta["node_binaries"] = {
                n: str(self.binary_for(n)) for n in self.nodes
            }
        return meta
    def policy_metadata(self):
        return {
            "commit_policy": self.commit_policy,
            "failover_ms": self.failover_ms,
            "heartbeat_ms": self.heartbeat_ms,
            "lease_window_ms": self.lease_window_ms,
            "lease_safety_margin_ms": self.lease_safety_margin_ms,
            "election_timeout_ms": self.election_timeout_ms,
        }
    def start(self, n, standalone=False, *, binary=None):
        require(n not in self.children, n)
        node_binary = Path(binary) if binary is not None else self.binary_for(n)
        directory = self.root / n
        directory.mkdir(exist_ok=True)
        http, grpc, wire = self.ports[n]
        env = {k: v for k, v in os.environ.items() if not k.startswith("REDDB_")}
        env.update(
            REDDB_AUTH="false",
            REDDB_REQUIRE_AUTH="false",
            REDDB_VAULT="false",
            REDDB_BOOTSTRAP_PRESET="simple",
        )
        role = "standalone" if standalone else "cluster-member"
        args = [
            node_binary,
            "server",
            "--no-auth",
            "--role",
            role,
            "--workers",
            str(self.workers),
            "--path",
            directory / "data.rdb",
            "--grpc-bind",
            f"{HOST}:{grpc}",
            "--http-bind",
            f"{HOST}:{http}",
            "--wire-bind",
            f"{HOST}:{wire}",
        ]
        if standalone:
            args.extend(["--storage-preset", "cluster"])
        else:
            env.update(
                REDDB_TOPOLOGY="cluster",
                REDDB_CLUSTER_ID=self.cluster_id,
                REDDB_CLUSTER_REPLICATION_FACTOR=str(self.replication_factor),
                REDDB_CLUSTER_COMMIT_POLICY=self.commit_policy,
                REDDB_CLUSTER_RANGES_PER_COLLECTION=str(self.ranges_per_collection),
                REDDB_CLUSTER_PEERS=self.peers,
                REDDB_NODE_ID=n,
                REDDB_CLUSTER_VOTERS=",".join(self.voters),
                REDDB_GRPC_ADVERTISE_ADDR=f"http://{HOST}:{self.relays[n].server_address[1]}",
                REDDB_CLUSTER_FAILURE_DOMAINS=self.failure_domains_env,
                REDDB_CLUSTER_FAILOVER_MS=str(self.failover_ms),
                REDDB_SUPERVISOR_HEARTBEAT_MS=str(self.heartbeat_ms),
                REDDB_SUPERVISOR_LEASE_WINDOW_MS=str(self.lease_window_ms),
                REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS=str(self.lease_safety_margin_ms),
                REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS=str(self.election_timeout_ms),
                REDDB_SUPERVISOR_SHARED_SECRET=self.secret,
            )
            if n in self.regions:
                env["REDDB_NODE_REGION"] = self.regions[n]
            if n in self.witnesses:
                env["REDDB_NODE_IS_WITNESS"] = "true"
            if self.extra_env:
                env.update(self.extra_env)
            if n in self.node_env:
                env.update(self.node_env[n])
        with (self.root / f"{n}.log").open("ab") as log:
            self.children[n] = subprocess.Popen(
                args,
                cwd=directory,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )
        self.paused_nodes.discard(n)
        self.journal.event(
            "start",
            node=n,
            mode=role,
            pid=self.children[n].pid,
            binary=str(node_binary),
        )
    def pause_process(self, node_id):
        """Freeze a running node process via SIGSTOP (POSIX only)."""
        if not supports_process_pause():
            raise ProcessPauseUnsupportedError(
                f"SIGSTOP/SIGCONT process pause is unsupported on platform {os.name!r}"
            )
        require(node_id in self.nodes, "unknown node", node_id)
        child = self.children.get(node_id)
        require(child is not None and child.poll() is None, "process not running", node_id)
        if node_id in self.paused_nodes:
            return
        child.send_signal(signal.SIGSTOP)
        self.paused_nodes.add(node_id)
        self.journal.event("pause_process", node=node_id, pid=getattr(child, "pid", None))
    def resume_process(self, node_id, *, ignore_not_paused=False):
        """Resume a SIGSTOP-paused node process via SIGCONT (POSIX only)."""
        if not supports_process_pause():
            if ignore_not_paused and node_id not in self.paused_nodes:
                return
            raise ProcessPauseUnsupportedError(
                f"SIGSTOP/SIGCONT process pause is unsupported on platform {os.name!r}"
            )
        require(node_id in self.nodes, "unknown node", node_id)
        if node_id not in self.paused_nodes:
            if ignore_not_paused:
                return
            raise AssertionError(("process is not paused", node_id))
        child = self.children.get(node_id)
        try:
            if child is not None and child.poll() is None:
                child.send_signal(signal.SIGCONT)
        finally:
            self.paused_nodes.discard(node_id)
        self.journal.event("resume_process", node=node_id, pid=getattr(child, "pid", None))
    def _resume_if_paused(self, node_id, child):
        if node_id not in self.paused_nodes:
            return
        sigcont = getattr(signal, "SIGCONT", None)
        try:
            if child is not None and child.poll() is None and sigcont is not None:
                child.send_signal(sigcont)
        except OSError:
            pass
        finally:
            self.paused_nodes.discard(node_id)
    def resume_all_paused(self):
        """Best-effort SIGCONT for every tracked paused node prior to teardown."""
        for node_id in list(self.paused_nodes):
            self._resume_if_paused(node_id, self.children.get(node_id))
    def stop(self, n, *, require_alive=False):
        child = self.children.get(n)
        if require_alive:
            require(child is not None and child.poll() is None, "process exited before fault", n)
        self._resume_if_paused(n, child)
        if child is not None:
            if child.poll() is None:
                child.kill()
            code = child.wait(timeout=40)
            del self.children[n]
            self.journal.event("stop", node=n, exit=code)
    def request(self, n, path, sql=None, *, timeout=None):
        require(self.children[n].poll() is None, "process exited", n, self.root)
        return http_request(HOST, self.ports[n][0], n, path, sql=sql, timeout=timeout)
    def sql(self, n, query, *, timeout=None):
        return self.request(n, "/query", query, timeout=timeout)
    def topology(self, n, table=None):
        collection = table or self.table
        state = self.request(n, f"/cluster/topology?collection={collection}")
        require(state["node_id"] == n and state["cluster_id"] == self.cluster_id, n, state)
        state["ranges"] = {
            r["range_id"]: r for r in state["ranges"] if r["collection"] == collection
        }
        return state
    def agreed(self, members=None, copies=False, initial=False):
        members = self.nodes if members is None else members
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
            if (
                len(view["ranges"]) != self.ranges_per_collection
                or view["ranges"].keys() != first["ranges"].keys()
            ):
                return None
            for rid, span in view["ranges"].items():
                base = first["ranges"][rid]
                if span["owner_id"] not in members or any(
                    span[k] != base[k]
                    for k in ("owner_id", "ownership_epoch", "slot_start", "slot_end")
                ):
                    return None
                if copies:
                    replicas = {span["owner_id"], *span["hot_mirror_replicas"]}
                    if len(replicas) < self.replication_factor or not replicas.issubset(
                        set(self.data_nodes)
                    ):
                        return None
                    if len(self.data_nodes) == self.replication_factor and replicas != set(
                        self.data_nodes
                    ):
                        return None
                    mark = span["local_applied_lsn"]
                    if mark is None or mark != base["local_applied_lsn"]:
                        return None
        return first
    def converge(self):
        state = wait(
            f"RF{self.replication_factor} convergence",
            lambda: self.agreed(copies=True),
        )
        self.journal.event("converged", ranges=state["ranges"])
        return state
    def insert(self, key):
        return (
            f"INSERT INTO {self.table} (id,payload) VALUES ({key},'sample-{key}') "
            "ON CONFLICT (id) DO NOTHING"
        )
    def write(self, n, key, *, retry=False, expected_error=None):
        value = f"sample-{key}"
        started = time.monotonic()
        try:
            reply = self.sql(n, self.insert(key))
        except ServerError as error:
            latency_ms = (time.monotonic() - started) * 1000.0
            outcome = "rejected" if error.code == "cluster_unavailable" else "uncertain"
            self.journal.record(
                key, value, outcome, latency_ms=latency_ms, node=n, error=str(error)
            )
            if not expected_error or (error.status, error.code) != expected_error:
                raise
            return
        except (OSError, http.client.HTTPException, ValueError) as error:
            latency_ms = (time.monotonic() - started) * 1000.0
            self.journal.record(
                key, value, "uncertain", latency_ms=latency_ms, node=n, error=str(error)
            )
            raise
        latency_ms = (time.monotonic() - started) * 1000.0
        self.journal.record(key, value, "ack", latency_ms=latency_ms, node=n, replay=retry)
        require(not expected_error, "isolated node confirmed a write", n, key, reply)
        require(reply.get("affected_rows", 0) == (0 if retry else 1), key, reply)
    def lost_reply(self, owner, span, key):
        rid = span["range_id"]
        before = int(self.topology(owner)["ranges"][rid]["local_applied_lsn"])
        con = http.client.HTTPConnection(HOST, self.ports[owner][0], timeout=10)
        try:
            con.request(
                "POST",
                "/query",
                json.dumps(dict(query=self.insert(key))),
                {"Content-Type": "application/json"},
            )
            def replicated():
                state = self.agreed(copies=True)
                return state and int(state["ranges"][rid]["local_applied_lsn"]) > before
            wait("write replicated before dropping response", replicated)
        finally:
            con.close()
        self.journal.record(key, f"sample-{key}", "uncertain", node=owner, fault="reply lost")
        self.write(owner, key, retry=True)
    def read(self, n, suffix=""):
        reply = self.sql(n, f"SELECT id,payload FROM {self.table}{suffix}")
        return [(r["values"]["id"], r["values"]["payload"]) for r in reply["result"]["records"]]
    def verify(self, members):
        for n in members:
            rows = self.read(n)
            uncertain = self.journal.check(rows)
            for key in self.journal.operations:
                require(
                    self.read(n, f" WHERE id={key}") == [r for r in rows if r[0] == key],
                    "point/scan mismatch",
                    n,
                    key,
                )
            self.journal.event("verified", node=n, rows=rows, uncertain=uncertain)
    def bootstrap(self):
        for n in self.nodes:
            self.start(n)
        wait("election", lambda: self.agreed(initial=True))
        self.sql(
            self.data_nodes[0],
            f"CREATE TABLE {self.table} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        )
        state = self.converge()
        by_owner = {r["owner_id"]: r for r in state["ranges"].values()}
        require(set(by_owner) == set(self.data_nodes), by_owner)
        for n, span in by_owner.items():
            self.write(n, keys(span, 1)[0])
        self.converge()
        self.verify(self.data_nodes)
        return by_owner
    def audit(self):
        for n in self.nodes:
            self.stop(n)
        for n in self.nodes:
            self.start(n)
        self.converge()
        self.verify(self.data_nodes)
        for n in self.nodes:
            self.stop(n)
        for n in self.data_nodes:
            self.start(n, standalone=True)
            wait("standalone", lambda: self.request(n, "/health/ready"))
            self.verify([n])
            self.stop(n)
