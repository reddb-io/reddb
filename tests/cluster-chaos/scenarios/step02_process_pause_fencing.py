"""ADR 0089 Step 2 live chaos qualification: SIGSTOP/SIGCONT process-pause fencing.

Verifies that freezing a range owner (and supervisor leader) via POSIX SIGSTOP
for longer than ``failover_ms + lease_window_ms`` causes the live 2-of-3 quorum
to promote a new owner cleanly, that the unfrozen former owner self-fences on
SIGCONT (accepting zero stale writes and serving zero stale reads), and that
the complete operation history is strictly linearizable with 3-node parity.
"""

from __future__ import annotations

from contextlib import ExitStack
import http.client
import os
from pathlib import Path
import time

from harness.client import ServerError, keys, require, wait
from harness.cluster import NODES, Cluster, supports_process_pause
from harness.journal import EvidenceBundle
from harness.linearizability import HistoryRecorder, check_linearizability
from harness.runner import Scenario

STEP02_TABLE = "pause_fencing_probe"


def _sql_escape(value: str) -> str:
    return value.replace("'", "''")


def _classify_server_error(error: ServerError) -> str:
    if (error.status, error.code) in (
        (503, "cluster_unavailable"),
        (421, "moved"),
    ):
        return "err"
    return "uncertain"


def _recorded_write(
    cluster: Cluster,
    history: HistoryRecorder,
    *,
    client_id: str,
    node: str,
    key: int,
    value: str,
    journal_kind: str = "upsert",
    timeout: float = 10.0,
    expected_error: tuple[int, str] | None = None,
) -> str:
    escaped = _sql_escape(value)
    sql = (
        f"INSERT INTO {cluster.table} (id, payload) VALUES ({key}, '{escaped}') "
        "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload"
    )
    handle = history.invoke(client_id, key, "write", value=value, node=node)
    started = time.monotonic()
    try:
        cluster.sql(node, sql, timeout=timeout)
    except ServerError as error:
        latency_ms = (time.monotonic() - started) * 1000.0
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        journal_outcome = "rejected" if outcome == "err" else "uncertain"
        cluster.journal.record(
            key,
            value,
            journal_outcome,
            kind=journal_kind,
            latency_ms=latency_ms,
            node=node,
            error=str(error),
        )
        if expected_error is None or (error.status, error.code) != expected_error:
            raise
        return outcome
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        latency_ms = (time.monotonic() - started) * 1000.0
        history.complete(handle, "uncertain", error=str(error))
        cluster.journal.record(
            key,
            value,
            "uncertain",
            kind=journal_kind,
            latency_ms=latency_ms,
            node=node,
            error=str(error),
        )
        raise

    latency_ms = (time.monotonic() - started) * 1000.0
    history.complete(handle, "ok", observed=value)
    cluster.journal.record(
        key,
        value,
        "ack",
        kind=journal_kind,
        latency_ms=latency_ms,
        node=node,
    )
    require(
        expected_error is None,
        "stale/isolated node unexpectedly confirmed a write",
        node,
        key,
        value,
    )
    return "ok"


def _recorded_read(
    cluster: Cluster,
    history: HistoryRecorder,
    *,
    client_id: str,
    node: str,
    key: int,
    timeout: float = 10.0,
    expected_error: tuple[int, str] | None = None,
) -> tuple[str, str | None]:
    sql = f"SELECT id, payload FROM {cluster.table} WHERE id = {key}"
    handle = history.invoke(client_id, key, "read", node=node)
    started = time.monotonic()
    try:
        reply = cluster.sql(node, sql, timeout=timeout)
    except ServerError as error:
        cluster.journal.record_latency((time.monotonic() - started) * 1000.0)
        outcome = _classify_server_error(error)
        history.complete(handle, outcome, error=str(error))
        if expected_error is None or (error.status, error.code) != expected_error:
            raise
        return outcome, None
    except (OSError, http.client.HTTPException, TimeoutError, ValueError) as error:
        cluster.journal.record_latency((time.monotonic() - started) * 1000.0)
        history.complete(handle, "uncertain", error=str(error))
        raise

    cluster.journal.record_latency((time.monotonic() - started) * 1000.0)
    records = reply["result"]["records"]
    require(len(records) <= 1, "duplicate rows returned for primary key", node, key, records)
    observed = None if not records else records[0]["values"]["payload"]
    history.complete(handle, "ok", observed=observed)
    require(
        expected_error is None,
        "stale/isolated node unexpectedly served a read",
        node,
        key,
        observed,
    )
    return "ok", observed


def process_pause_fencing(cluster: Cluster, *, root: Path | None = None) -> dict:
    """Freeze a live owner with SIGSTOP, failover, write quorum, SIGCONT, and verify fencing."""
    if not supports_process_pause():
        return {
            "skipped": True,
            "skip_reason": (
                f"step02.pause_owner requires POSIX SIGSTOP/SIGCONT "
                f"(unsupported on platform {os.name!r})"
            ),
        }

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

    supervisor_leader = state["supervisor_leader_id"]
    supervisor_term_before = state["supervisor_term"]
    paused_owner = supervisor_leader
    survivors = tuple(n for n in NODES if n != paused_owner)
    span = by_owner[paused_owner]
    rid = span["range_id"]
    old_epoch = span["ownership_epoch"]

    k_base1, k_base2, k_new1, k_new2, k_stale, k_post_heal = keys(span, 6)
    k_ctrl = keys(by_owner[survivors[0]], 1)[0]

    # 1. Baseline writes before fault injection.
    _recorded_write(
        cluster, history, client_id="setup", node=paused_owner, key=k_base1,
        value="base-1", journal_kind="insert",
    )
    _recorded_write(
        cluster, history, client_id="setup", node=paused_owner, key=k_base2,
        value="base-2", journal_kind="insert",
    )
    _recorded_write(
        cluster, history, client_id="setup", node=survivors[0], key=k_ctrl,
        value="ctrl-base", journal_kind="insert",
    )
    cluster.converge()
    for node in NODES:
        _, v1 = _recorded_read(cluster, history, client_id=f"base-{node}", node=node, key=k_base1)
        _, v2 = _recorded_read(cluster, history, client_id=f"base-{node}", node=node, key=k_base2)
        _, vc = _recorded_read(cluster, history, client_id=f"base-{node}", node=node, key=k_ctrl)
        require((v1, v2, vc) == ("base-1", "base-2", "ctrl-base"), node, v1, v2, vc)

    # 2. Freeze range owner + supervisor leader via SIGSTOP for > failover_ms + lease_window_ms.
    min_pause_s = (cluster.failover_ms + cluster.lease_window_ms + 500) / 1000.0
    paused_pid = cluster.children[paused_owner].pid
    pause_started = time.monotonic()
    cluster.pause_process(paused_owner)
    cluster.journal.event(
        "owner_sigstop",
        owner=paused_owner,
        rid=rid,
        old_epoch=old_epoch,
        supervisor_term=supervisor_term_before,
        min_pause_s=round(min_pause_s, 3),
    )

    try:
        def _promoted():
            agreed = cluster.agreed(survivors)
            if not agreed:
                return None
            if agreed["supervisor_leader_id"] == paused_owner:
                return None
            current = agreed["ranges"][rid]
            if current["owner_id"] in survivors and current["ownership_epoch"] > old_epoch:
                return agreed
            return None

        promoted_state = wait("survivor promotion during SIGSTOP", _promoted)
        recovery_ms = (time.monotonic() - pause_started) * 1000.0
        current = promoted_state["ranges"][rid]
        new_owner = current["owner_id"]
        new_epoch = current["ownership_epoch"]
        cluster.journal.event(
            "owner_promoted_while_paused",
            rid=rid,
            old_owner=paused_owner,
            new_owner=new_owner,
            old_epoch=old_epoch,
            new_epoch=new_epoch,
            new_leader=promoted_state["supervisor_leader_id"],
            new_term=promoted_state["supervisor_term"],
            recovery_ms=round(recovery_ms, 3),
        )

        # 3. Commit updates to existing keys + new keys through the live quorum while frozen.
        _recorded_write(
            cluster, history, client_id="quorum", node=new_owner, key=k_base1,
            value="post-pause-update-1", journal_kind="update",
        )
        _recorded_write(
            cluster, history, client_id="quorum", node=survivors[1], key=k_base2,
            value="post-pause-update-2", journal_kind="update",
        )
        _recorded_write(
            cluster, history, client_id="quorum", node=new_owner, key=k_new1,
            value="post-pause-new-1", journal_kind="insert",
        )
        _recorded_write(
            cluster, history, client_id="quorum", node=survivors[0], key=k_new2,
            value="post-pause-new-2", journal_kind="insert",
        )
        _recorded_write(
            cluster, history, client_id="quorum", node=survivors[0], key=k_ctrl,
            value="ctrl-post-pause", journal_kind="update",
        )

        for node in survivors:
            for key, expected_val in (
                (k_base1, "post-pause-update-1"),
                (k_base2, "post-pause-update-2"),
                (k_new1, "post-pause-new-1"),
                (k_new2, "post-pause-new-2"),
                (k_ctrl, "ctrl-post-pause"),
            ):
                _, observed = _recorded_read(
                    cluster, history, client_id=f"quorum-{node}", node=node, key=key,
                )
                require(observed == expected_val, "survivor read mismatch", node, key, observed)

        # Guarantee the process remained frozen strictly longer than failover_ms + lease_window_ms.
        remaining_pause = min_pause_s - (time.monotonic() - pause_started)
        if remaining_pause > 0:
            time.sleep(remaining_pause)

        # Isolate gRPC relays right before SIGCONT so wake-up fencing relies strictly on local
        # monotonic lease expiry rather than racing a fresh peer heartbeat.
        cluster.relays[paused_owner].cut()
        for survivor in survivors:
            cluster.relays[survivor].cut(paused_pid)

        # 4. Resume frozen former owner via SIGCONT and immediately probe both nodes.
        actual_pause_ms = (time.monotonic() - pause_started) * 1000.0
        cluster.resume_process(paused_owner)
        cluster.journal.event(
            "owner_sigcont",
            owner=paused_owner,
            pause_duration_ms=round(actual_pause_ms, 3),
        )

        wait(
            "unfrozen former owner reports expired lease",
            lambda: not cluster.topology(paused_owner)["lease_valid"],
            seconds=10,
        )

        # Assert ZERO stale writes accepted by unfrozen former owner.
        _recorded_write(
            cluster,
            history,
            client_id="stale-probe",
            node=paused_owner,
            key=k_stale,
            value="stale-from-unfrozen-owner",
            journal_kind="insert",
            timeout=4.0,
            expected_error=(503, "cluster_unavailable"),
        )
        _recorded_write(
            cluster,
            history,
            client_id="stale-probe",
            node=paused_owner,
            key=k_base1,
            value="stale-overwrite-from-unfrozen-owner",
            journal_kind="update",
            timeout=4.0,
            expected_error=(503, "cluster_unavailable"),
        )

        # Assert ZERO stale reads served by unfrozen former owner while fenced.
        _recorded_read(
            cluster,
            history,
            client_id="stale-probe",
            node=paused_owner,
            key=k_base1,
            timeout=4.0,
            expected_error=(503, "cluster_unavailable"),
        )
        _recorded_read(
            cluster,
            history,
            client_id="stale-probe",
            node=paused_owner,
            key=k_new1,
            timeout=4.0,
            expected_error=(503, "cluster_unavailable"),
        )

        # Immediately probe the new owner and confirm live quorum data is intact.
        for key, expected_val in (
            (k_base1, "post-pause-update-1"),
            (k_base2, "post-pause-update-2"),
            (k_new1, "post-pause-new-1"),
            (k_new2, "post-pause-new-2"),
            (k_stale, None),
        ):
            _, observed = _recorded_read(
                cluster, history, client_id="new-owner-probe", node=new_owner, key=key,
            )
            require(observed == expected_val, "new owner probe mismatch", key, observed)

        # 5. Heal relays and probe the formerly frozen node immediately during/after heal.
        for gate in cluster.relays.values():
            gate.heal()
        cluster.journal.event("relays_healed_after_sigcont", owner=paused_owner)

        heal_deadline = time.monotonic() + 20.0
        healed_read_ok = False
        while time.monotonic() < heal_deadline:
            try:
                _, observed = _recorded_read(
                    cluster,
                    history,
                    client_id="heal-probe",
                    node=paused_owner,
                    key=k_base1,
                    timeout=3.0,
                )
            except ServerError as error:
                require(
                    (error.status, error.code)
                    in (
                        (503, "cluster_unavailable"),
                        (421, "moved"),
                        (504, "forward_uncertain"),
                    ),
                    "unexpected error probing healed former owner",
                    error,
                )
                time.sleep(0.1)
                continue
            except (OSError, http.client.HTTPException, TimeoutError):
                time.sleep(0.1)
                continue
            require(
                observed == "post-pause-update-1",
                "stale read served by healed former owner",
                observed,
            )
            healed_read_ok = True
            break
        require(healed_read_ok, "healed former owner never served a fresh read before deadline")

        cluster.converge()

        # Post-heal write routed through the formerly frozen node to prove full recovery.
        _recorded_write(
            cluster,
            history,
            client_id="post-heal",
            node=paused_owner,
            key=k_post_heal,
            value="post-heal-ok",
            journal_kind="insert",
        )
        cluster.converge()
    finally:
        cluster.resume_process(paused_owner, ignore_not_paused=True)
        for gate in cluster.relays.values():
            gate.heal()

    # 6. Verify exact 3-node parity across all keys and full linearizability.
    expected_final = {
        k_base1: "post-pause-update-1",
        k_base2: "post-pause-update-2",
        k_new1: "post-pause-new-1",
        k_new2: "post-pause-new-2",
        k_ctrl: "ctrl-post-pause",
        k_post_heal: "post-heal-ok",
        k_stale: None,
    }
    for node in NODES:
        for key, expected_val in expected_final.items():
            _, observed = _recorded_read(
                cluster, history, client_id=f"parity-{node}", node=node, key=key,
            )
            require(
                observed == expected_val,
                "post-heal 3-node parity mismatch",
                node,
                key,
                observed,
                expected_val,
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
    require(lin_result.ok, "linearizability violation in step02.pause_owner", lin_result.violation)

    cluster.verify(NODES)
    cluster.audit()

    return {
        "skipped": False,
        "epochs": {
            "before": {rid: old_epoch},
            "after": {rid: new_epoch},
        },
        "recovery_ms": recovery_ms,
        "metrics": {
            "paused_owner": paused_owner,
            "new_owner": new_owner,
            "pause_duration_ms": round(actual_pause_ms, 3),
            "history_summary": history.summary(),
            "history_path": history_path,
            "linearizability": lin_result.to_dict(),
        },
    }


def run_step02_pause_owner(binary, root, *, seed=None, commit=None):
    scenario_name = "step02.pause_owner"
    root_path = Path(root)
    if not supports_process_pause():
        reason = (
            f"step02.pause_owner requires POSIX SIGSTOP/SIGCONT "
            f"(unsupported on platform {os.name!r})"
        )
        bundle = EvidenceBundle(
            scenario=scenario_name,
            passed=True,
            topology={"nodes": list(NODES), "replication_factor": len(NODES)},
            policy={"requires_posix_sigstop": True},
            commit=commit or os.environ.get("REDDB_COMMIT") or os.environ.get("GITHUB_SHA") or "unknown",
            seed=seed,
            metrics={"skipped": True, "skip_reason": reason},
        )
        bundle.write(root_path / "evidence.json")
        return bundle

    with ExitStack() as stack:
        cluster = Cluster(
            binary,
            root_path,
            stack,
            cluster_id="step02-pause-fencing",
            table=STEP02_TABLE,
        )
        try:
            outcome = process_pause_fencing(cluster, root=root_path)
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
        name="step02.pause_owner",
        suite="step02",
        case="pause_owner",
        description=(
            "SIGSTOP/SIGCONT process-pause fencing: freeze owner past failover+lease window, "
            "commit on live quorum, verify self-fencing and exact linearizability"
        ),
        fn=run_step02_pause_owner,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
