"""ADR 0089 Step 3 live chaos qualification: concurrent linearizability under relay faults.

Boots a 3-node RF=3 cluster behind the harness TCP Relay and drives concurrent
multi-client overlapping reads and writes across a small contention keyset
(k0..k7) while injecting asymmetric delay, reply-drop, minority partition, and
heal transitions. Verifies the entire recorded operation history with the exact
Wing-Gong / Porcupine linearizability checker.
"""

from __future__ import annotations

from contextlib import ExitStack
import http.client
from pathlib import Path
import random
import threading
import time

from harness.client import NodeClient, ServerError, keys, require, wait
from harness.cluster import NODES, Cluster
from harness.journal import EvidenceBundle
from harness.linearizability import HistoryRecorder, check_linearizability
from harness.runner import Scenario

STEP03_TABLE = "lin_partition_probe"
KEY_LABELS = tuple(f"k{i}" for i in range(8))


def _sql_escape(value: str) -> str:
    return value.replace("'", "''")


def _classify_server_error(error: ServerError) -> str:
    if (error.status, error.code) in (
        (503, "cluster_unavailable"),
        (421, "moved"),
    ):
        return "err"
    return "uncertain"


def _build_contention_key_map(by_owner: dict[str, dict]) -> dict[str, int]:
    """Select 8 integer keys (k0..k7) distributed across all 3 range owners."""
    counts = (3, 3, 2)
    sql_ids: list[int] = []
    for node, count in zip(NODES, counts):
        sql_ids.extend(keys(by_owner[node], count))
    require(len(sql_ids) == len(KEY_LABELS) and len(set(sql_ids)) == len(KEY_LABELS), sql_ids)
    return dict(zip(KEY_LABELS, sql_ids))


def _single_client_op(
    client: NodeClient,
    table: str,
    history: HistoryRecorder,
    journal,
    *,
    client_id: str,
    key_label: str,
    sql_id: int,
    kind: str,
    value: str | None = None,
    timeout: float = 2.5,
) -> tuple[str, str | None]:
    handle = history.invoke(client_id, key_label, kind, value=value, node=client.node)
    started = time.monotonic()
    try:
        if kind == "write":
            assert value is not None
            escaped = _sql_escape(value)
            client.sql(
                f"INSERT INTO {table} (id, payload) VALUES ({sql_id}, '{escaped}') "
                "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload",
                timeout=timeout,
            )
            journal.record_latency((time.monotonic() - started) * 1000.0)
            history.complete(handle, "ok", observed=value)
            return "ok", value
        reply = client.sql(
            f"SELECT id, payload FROM {table} WHERE id = {sql_id}",
            timeout=timeout,
        )
        journal.record_latency((time.monotonic() - started) * 1000.0)
        records = reply["result"]["records"]
        require(len(records) <= 1, "duplicate primary-key rows", client.node, key_label, records)
        observed = None if not records else records[0]["values"]["payload"]
        history.complete(handle, "ok", observed=observed)
        return "ok", observed
    except ServerError as error:
        journal.record_latency((time.monotonic() - started) * 1000.0)
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        return outcome, None
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        journal.record_latency((time.monotonic() - started) * 1000.0)
        history.complete(handle, "uncertain", error=str(error))
        return "uncertain", None


def linearizability_partition(
    cluster: Cluster,
    *,
    root: Path | None = None,
    seed: int = 0,
    num_clients: int = 6,
) -> dict:
    """Run concurrent multi-client R/W traffic across relay faults and verify linearizability."""
    history = HistoryRecorder()

    for node in NODES:
        cluster.start(node)
    wait("election", lambda: cluster.agreed(initial=True))
    cluster.sql(
        NODES[0],
        f"CREATE TABLE {cluster.table} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    state = cluster.converge()
    by_owner = {r["owner_id"]: r for r in state["ranges"].values()}
    require(set(by_owner) == set(NODES), "expected one range per data node", by_owner)

    key_map = _build_contention_key_map(by_owner)
    clients = {n: NodeClient(n, cluster.ports[n][0]) for n in NODES}

    minority = state["supervisor_leader_id"]
    majority = tuple(n for n in NODES if n != minority)
    span = by_owner[minority]
    rid = span["range_id"]
    old_epoch = span["ownership_epoch"]

    stop_event = threading.Event()
    worker_errors: list[tuple[str, BaseException]] = []
    worker_errors_lock = threading.Lock()

    def _worker(worker_idx: int) -> None:
        client_id = f"client-{worker_idx}"
        rng = random.Random((seed or 0) * 997 + worker_idx + 17)
        seq = 0
        try:
            while not stop_event.is_set():
                key_label = rng.choice(KEY_LABELS)
                sql_id = key_map[key_label]
                node = rng.choice(NODES)
                is_write = rng.random() < 0.5
                if is_write:
                    seq += 1
                    val = f"c{worker_idx}-s{seq}"
                    _single_client_op(
                        clients[node],
                        cluster.table,
                        history,
                        cluster.journal,
                        client_id=client_id,
                        key_label=key_label,
                        sql_id=sql_id,
                        kind="write",
                        value=val,
                    )
                else:
                    _single_client_op(
                        clients[node],
                        cluster.table,
                        history,
                        cluster.journal,
                        client_id=client_id,
                        key_label=key_label,
                        sql_id=sql_id,
                        kind="read",
                    )
                time.sleep(0.01)
        except BaseException as exc:
            with worker_errors_lock:
                worker_errors.append((client_id, exc))

    threads = [
        threading.Thread(target=_worker, args=(idx,), name=f"lin-worker-{idx}", daemon=True)
        for idx in range(num_clients)
    ]
    for thread in threads:
        thread.start()

    recovery_ms: float | None = None
    new_epoch = old_epoch
    new_owner = minority

    try:
        # Phase 1: Healthy concurrent baseline traffic.
        cluster.journal.event("phase_baseline", keys=list(KEY_LABELS), clients=num_clients)
        time.sleep(1.0)

        # Phase 2: Asymmetric relay latency injection.
        cluster.journal.event(
            "phase_delay",
            minority=minority,
            minority_delay_ms=120,
            peer=majority[0],
            peer_delay_ms=60,
        )
        cluster.relays[minority].set_delay(120)
        cluster.relays[majority[0]].set_delay(60)
        time.sleep(1.2)
        cluster.relays[minority].set_delay(0)
        cluster.relays[majority[0]].set_delay(0)

        # Phase 3: Asymmetric reply drops on minority relay (induces uncertain RPCs).
        cluster.journal.event("phase_drop_replies", minority=minority)
        cluster.relays[minority].set_drop_replies(True)
        time.sleep(1.2)
        cluster.relays[minority].set_drop_replies(False)

        # Phase 4: Full asymmetric minority partition & failover.
        minority_pid = cluster.children[minority].pid
        recovery_started = time.monotonic()
        cluster.journal.event("phase_partition_cut", minority=minority, majority=list(majority))
        cluster.relays[minority].cut()
        for peer in majority:
            cluster.relays[peer].cut(minority_pid)

        def _fenced_and_promoted():
            agreed = cluster.agreed(majority)
            if not agreed:
                return None
            if cluster.topology(minority)["lease_valid"]:
                return None
            current = agreed["ranges"][rid]
            if current["owner_id"] in majority and current["ownership_epoch"] > old_epoch:
                return current
            return None

        promoted = wait(
            "majority promoted range and isolated minority lost its lease",
            _fenced_and_promoted,
        )
        recovery_ms = (time.monotonic() - recovery_started) * 1000.0
        new_owner = promoted["owner_id"]
        new_epoch = promoted["ownership_epoch"]
        cluster.journal.event(
            "phase_partition_promoted",
            rid=rid,
            old_owner=minority,
            new_owner=new_owner,
            old_epoch=old_epoch,
            new_epoch=new_epoch,
            recovery_ms=round(recovery_ms, 3),
        )
        # Continue hammering both majority and isolated minority after promotion.
        time.sleep(1.5)

        # Phase 5: Heal relays while workers remain active to catch catchup stale reads.
        for gate in cluster.relays.values():
            gate.heal()
        cluster.journal.event("phase_healed")
        time.sleep(1.2)
    finally:
        stop_event.set()
        for gate in cluster.relays.values():
            gate.heal()
        for thread in threads:
            thread.join(timeout=15.0)

    for thread in threads:
        require(not thread.is_alive(), "worker thread did not terminate before verification", thread.name)
    require(not worker_errors, "worker thread failed unexpectedly", worker_errors)

    # Phase 6: Final convergence, cross-node parity reads, and exact linearizability check.
    cluster.converge()
    per_node_final: dict[str, dict[str, str | None]] = {n: {} for n in NODES}
    for node in NODES:
        for key_label, sql_id in key_map.items():
            outcome, observed = _single_client_op(
                clients[node],
                cluster.table,
                history,
                cluster.journal,
                client_id=f"final-{node}",
                key_label=key_label,
                sql_id=sql_id,
                kind="read",
                timeout=10.0,
            )
            require(outcome == "ok", "final parity read failed", node, key_label, outcome)
            per_node_final[node][key_label] = observed

    baseline_final = per_node_final[NODES[0]]
    for node in NODES[1:]:
        require(
            per_node_final[node] == baseline_final,
            "post-heal 3-node final state divergence",
            NODES[0],
            baseline_final,
            node,
            per_node_final[node],
        )

    summary = history.summary()
    require(
        summary["by_outcome"]["ok"] > 0 and summary["by_kind"]["write"] > 0,
        "workload did not complete enough operations for linearizability verification",
        summary,
    )

    lin_result = check_linearizability(history)
    history_path = None
    if root is not None:
        history_path = str(history.write_json(Path(root) / "history.json"))
    cluster.journal.event(
        "linearizability_checked",
        ok=lin_result.ok,
        checked_keys=lin_result.checked_keys,
        ops_checked=lin_result.ops_checked,
        violation=lin_result.violation,
    )
    require(
        lin_result.ok,
        "linearizability violation in step03.linearizability_partition",
        lin_result.violation,
    )

    return {
        "epochs": {
            "before": {rid: old_epoch},
            "after": {rid: new_epoch},
        },
        "recovery_ms": recovery_ms,
        "metrics": {
            "minority_owner": minority,
            "promoted_owner": new_owner,
            "key_count": len(KEY_LABELS),
            "num_clients": num_clients,
            "history_summary": summary,
            "history_path": history_path,
            "linearizability": lin_result.to_dict(),
        },
    }


def run_step03_linearizability_partition(binary, root, *, seed=None, commit=None):
    scenario_name = "step03.linearizability_partition"
    root_path = Path(root)
    with ExitStack() as stack:
        cluster = Cluster(
            binary,
            root_path,
            stack,
            cluster_id="step03-linearizability",
            table=STEP03_TABLE,
        )
        try:
            outcome = linearizability_partition(cluster, root=root_path, seed=seed or 0)
        except BaseException as exc:
            bundle = EvidenceBundle.from_journal(
                scenario_name,
                cluster.journal,
                passed=False,
                topology=cluster.topology_metadata(),
                policy=cluster.policy_metadata(),
                commit=commit,
                seed=seed,
                error=str(exc),
            )
            bundle.write(root_path / "evidence.json")
            raise

        bundle = EvidenceBundle.from_journal(
            scenario_name,
            cluster.journal,
            passed=True,
            topology=cluster.topology_metadata(),
            policy=cluster.policy_metadata(),
            commit=commit,
            seed=seed,
            epochs=outcome.get("epochs"),
            recovery_ms=outcome.get("recovery_ms"),
            metrics=outcome.get("metrics"),
        )
        bundle.write(root_path / "evidence.json")
        return bundle


SCENARIOS = (
    Scenario(
        name="step03.linearizability_partition",
        suite="step03",
        case="linearizability_partition",
        description=(
            "Concurrent multi-client linearizability under asymmetric relay delay, "
            "reply drops, minority partition failover, and heal"
        ),
        fn=run_step03_linearizability_partition,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
