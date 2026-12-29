"""ADR 0089 qualification workload: Customer records & AI credits bounded-counter escrow."""

from __future__ import annotations

from contextlib import ExitStack
import time

from harness.client import NodeClient, keys, require, wait
from harness.cluster import NODES, Cluster
from harness.journal import EvidenceBundle
from harness.runner import Scenario
from oracles.credits_oracle import (
    AllocationRecord,
    CapExceededError,
    ConflictingSettlementError,
    CreditsEscrowOracle,
    GrantExpiredError,
    OptimisticCasError,
    StaleDirectoryError,
    StaleHolderError,
    VersionedAccountDirectory,
)


CREDITS_TABLE = "credit_allocations"
ORG_ID = "org-saopaulo-01"
BILLING_WINDOW = "2026-12"
HOME_REGION = "sa-east-1"


def _sql_escape(value: str) -> str:
    return value.replace("'", "''")


class ClusterAllocationStore:
    """Persists serialized AllocationRecord rows via single-key conditional SQL CAS."""

    def __init__(self, clients, *, table=CREDITS_TABLE, journal=None):
        self.clients = dict(clients)
        self.table = table
        self.journal = journal

    def create_table(self, node: str) -> None:
        self.clients[node].sql(
            f"CREATE TABLE {self.table} "
            "(id BIGINT PRIMARY KEY, version BIGINT, payload TEXT) "
            "PARTITION BY HASH (id)"
        )

    def insert_initial(
        self,
        node: str,
        account_key: int,
        record: AllocationRecord,
        *,
        op_id: str,
    ) -> None:
        payload = record.to_json()
        escaped = _sql_escape(payload)
        started = time.monotonic()
        reply = self.clients[node].sql(
            f"INSERT INTO {self.table} (id, version, payload) "
            f"VALUES ({account_key}, {record.version}, '{escaped}') "
            "ON CONFLICT (id) DO NOTHING"
        )
        latency_ms = (time.monotonic() - started) * 1000.0
        require(reply.get("affected_rows", 0) == 1, "initial insert failed", node, reply)
        if self.journal is not None:
            self.journal.record(
                account_key,
                payload,
                "ack",
                op_id=op_id,
                kind="insert",
                latency_ms=latency_ms,
                node=node,
                version=record.version,
            )

    def cas_update(
        self,
        node: str,
        account_key: int,
        expected_version: int,
        next_record: AllocationRecord,
        *,
        op_id: str,
        expect_conflict: bool = False,
    ) -> bool:
        payload = next_record.to_json()
        escaped = _sql_escape(payload)
        started = time.monotonic()
        reply = self.clients[node].sql(
            f"UPDATE {self.table} "
            f"SET version = {next_record.version}, payload = '{escaped}' "
            f"WHERE id = {account_key} AND version = {expected_version} "
            "RETURNING id, version"
        )
        latency_ms = (time.monotonic() - started) * 1000.0
        records = reply.get("result", {}).get("records", [])
        updated = len(records) == 1 or reply.get("affected_rows", 0) == 1
        if updated:
            if records:
                returned_ver = int(records[0]["values"]["version"])
                require(
                    returned_ver == next_record.version,
                    "CAS returned unexpected version",
                    returned_ver,
                    next_record.version,
                )
            if self.journal is not None:
                self.journal.record(
                    account_key,
                    payload,
                    "ack",
                    op_id=op_id,
                    kind="update",
                    latency_ms=latency_ms,
                    node=node,
                    version=next_record.version,
                )
            if expect_conflict:
                raise AssertionError(
                    f"stale CAS unexpectedly succeeded on {node} at version {expected_version}"
                )
            return True

        if self.journal is not None:
            self.journal.record(
                account_key,
                payload,
                "rejected",
                op_id=op_id,
                kind="update",
                latency_ms=latency_ms,
                node=node,
                expected_version=expected_version,
                reason="cas_version_mismatch",
            )
        if not expect_conflict:
            raise OptimisticCasError(
                f"CAS update failed on {node} for key={account_key} expected_version={expected_version}"
            )
        return False

    def read_account(self, node: str, account_key: int) -> AllocationRecord:
        reply = self.clients[node].sql(
            f"SELECT id, version, payload FROM {self.table} WHERE id = {account_key}"
        )
        records = reply.get("result", {}).get("records", [])
        require(len(records) == 1, "expected exactly 1 allocation record", node, account_key, records)
        row = records[0]["values"]
        record = AllocationRecord.from_json(row["payload"])
        require(
            int(row["version"]) == record.version,
            "row version column mismatch with JSON payload",
            node,
            row["version"],
            record.version,
        )
        return record


def _commit_transition(store, oracle, node, account_key, op_id, transition_fn):
    """Apply transition speculatively, CAS-commit to RedDB, then advance oracle."""
    expected_version = oracle.account().version
    candidate = oracle.clone()
    transition_fn(candidate)
    next_record = candidate.account()
    require(
        next_record.version == expected_version + 1,
        "mutating transition must advance allocation version by 1",
        expected_version,
        next_record.version,
    )
    store.cas_update(node, account_key, expected_version, next_record, op_id=op_id)
    transition_fn(oracle)
    return oracle.account()


def _verify_nodes_parity(
    store,
    oracle,
    nodes,
    account_key,
    *,
    control_key=None,
    control_oracle=None,
    journal=None,
    stage="parity",
):
    for node in nodes:
        persisted = store.read_account(node, account_key)
        oracle.verify_persisted_account(persisted)
        checked_rows = [(account_key, persisted.to_json())]
        if control_key is not None and control_oracle is not None:
            control_persisted = store.read_account(node, control_key)
            control_oracle.verify_persisted_account(control_persisted)
            checked_rows.append((control_key, control_persisted.to_json()))
        if journal is not None:
            journal.check(checked_rows)
            journal.event(
                stage,
                node=node,
                version=persisted.version,
                settled_total=persisted.settled_total,
                free_pool=persisted.free_pool,
            )


def credits_escrow_workload(cluster):
    """Execute the full ADR 0089 AI Credits qualification workload on an RF=3 cluster."""
    for node in NODES:
        cluster.start(node)
    wait("election", lambda: cluster.agreed(initial=True))

    clients = {n: NodeClient(n, cluster.ports[n][0]) for n in NODES}
    store = ClusterAllocationStore(clients, table=cluster.table, journal=cluster.journal)
    store.create_table(NODES[0])
    state = cluster.converge()

    by_owner = {r["owner_id"]: r for r in state["ranges"].values()}
    require(set(by_owner) == set(NODES), "expected one range per data node", by_owner)
    owner = NODES[0]
    survivors = (NODES[1], NODES[2])
    span = by_owner[owner]
    rid = span["range_id"]
    account_key = keys(span, 1)[0]
    control_key = keys(by_owner[NODES[1]], 1)[0]

    # Step 0: Versioned directory freshness check + initial serialized allocation record (cap=100).
    t0 = 1_000_000
    directory = VersionedAccountDirectory(max_freshness_ms=5_000)
    directory.register_account(ORG_ID, HOME_REGION, version=1)
    directory.fetch(ORG_ID, now_ms=t0)

    oracle = CreditsEscrowOracle(
        org_id=ORG_ID,
        billing_window=BILLING_WINDOW,
        cap=100,
        directory=directory,
    )
    store.insert_initial(owner, account_key, oracle.account(), op_id="credits-init")

    # Also seed an unrelated control allocation on a separate range.
    control_oracle = CreditsEscrowOracle(
        org_id="org-control-02",
        billing_window=BILLING_WINDOW,
        cap=50,
    )
    store.insert_initial(NODES[1], control_key, control_oracle.account(), op_id="control-init")
    cluster.converge()

    # Verify stale directory cache cannot authorize new grants.
    try:
        oracle.issue_grant(
            "grant-stale-dir",
            HOME_REGION,
            "holder-sp-a",
            10,
            expires_at_ms=t0 + 60_000,
            now_ms=t0 + 6_000,
        )
    except StaleDirectoryError:
        cluster.journal.event("stale_directory_rejected", age_ms=6_000)
    else:
        raise AssertionError("stale directory read unexpectedly authorized a grant")

    # Step 1: Cap 100, issue grants 60 & 25, verify free pool 15, reject grant of 16.
    _commit_transition(
        store,
        oracle,
        owner,
        account_key,
        "issue-grant-1",
        lambda o: o.issue_grant(
            "grant-1",
            HOME_REGION,
            "holder-sp-a",
            60,
            expires_at_ms=t0 + 60_000,
            now_ms=t0 + 100,
        ),
    )
    _commit_transition(
        store,
        oracle,
        owner,
        account_key,
        "issue-grant-2",
        lambda o: o.issue_grant(
            "grant-2",
            "us-east-1",
            "holder-us-b",
            25,
            expires_at_ms=t0 + 30_000,
            now_ms=t0 + 200,
        ),
    )
    require(oracle.free_pool() == 15, "expected free_pool=15", oracle.free_pool())
    _verify_nodes_parity(
        store,
        oracle,
        NODES,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="after_grants",
    )

    # Reject over-cap grant of 16.
    try:
        oracle.issue_grant(
            "grant-3-overcap",
            "eu-west-1",
            "holder-eu-c",
            16,
            expires_at_ms=t0 + 60_000,
            now_ms=t0 + 300,
        )
    except CapExceededError:
        cluster.journal.event("over_cap_grant_rejected", attempted=16, free_pool=15)
    else:
        raise AssertionError("over-cap grant of 16 was unexpectedly accepted")

    # Prove conditional CAS rejects stale expected_version=0 on live cluster.
    stale_dummy = oracle.clone().account()
    stale_dummy.version = 1
    stale_dummy.free_pool = 99
    store.cas_update(
        owner,
        account_key,
        expected_version=0,
        next_record=stale_dummy,
        op_id="stale-cas-check",
        expect_conflict=True,
    )

    # Step 2: Reserve & settle 40 on grant-1 -> duplicate settle -> 20 left, free pool still 15.
    _commit_transition(
        store,
        oracle,
        owner,
        account_key,
        "reserve-req-001",
        lambda o: o.reserve(
            "grant-1",
            "holder-sp-a",
            1,
            "req-001",
            50,
            now_ms=t0 + 400,
        ),
    )
    _commit_transition(
        store,
        oracle,
        owner,
        account_key,
        "settle-req-001",
        lambda o: o.settle("grant-1", "holder-sp-a", 1, "req-001", 40),
    )

    # Duplicate settlement of same request_id must be idempotent (zero double charge).
    ver_before_dup = oracle.account().version
    oracle.settle("grant-1", "holder-sp-a", 1, "req-001", 40)
    require(oracle.account().version == ver_before_dup, "duplicate settle mutated version")
    require(oracle.grant("grant-1").settled == 40, "duplicate settle double-charged")
    require(oracle.grant("grant-1").remaining_spendable() == 20, "expected 20 remaining")
    require(oracle.free_pool() == 15, "free pool must still be 15 after settlement")

    # Conflicting duplicate settlement must fail loudly.
    try:
        oracle.settle("grant-1", "holder-sp-a", 1, "req-001", 41)
    except ConflictingSettlementError:
        cluster.journal.event("conflicting_settle_rejected", request_id="req-001")
    else:
        raise AssertionError("conflicting duplicate settlement was accepted")

    _verify_nodes_parity(
        store,
        oracle,
        NODES,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="after_settle",
    )

    # Step 3: Interrupt grant return halfway + kill range owner + failover.
    _commit_transition(
        store,
        oracle,
        owner,
        account_key,
        "begin-return-grant-1",
        lambda o: o.begin_return("grant-1", "holder-sp-a", 1, 20),
    )
    require(oracle.free_pool() == 15, "half-completed return must not release free_pool")
    require(oracle.grant("grant-1").holder_epoch == 2, "begin_return must fence holder_epoch")

    recovery_started = time.monotonic()
    cluster.stop(owner, require_alive=True)
    cluster.journal.event(
        "owner_killed_mid_return",
        owner=owner,
        rid=rid,
        version=oracle.account().version,
    )

    def _promoted():
        agreed = cluster.agreed(survivors)
        if agreed:
            current = agreed["ranges"][rid]
            if current["ownership_epoch"] > span["ownership_epoch"]:
                return current
        return None

    promoted = wait("range failover after mid-return owner kill", _promoted)
    recovery_ms = (time.monotonic() - recovery_started) * 1000.0
    new_owner = promoted["owner_id"]
    cluster.journal.event(
        "range_promoted",
        rid=rid,
        new_owner=new_owner,
        old_epoch=span["ownership_epoch"],
        new_epoch=promoted["ownership_epoch"],
        recovery_ms=round(recovery_ms, 3),
    )

    # Verify surviving nodes see pending_return=20 and free_pool=15 before return completes.
    _verify_nodes_parity(
        store,
        oracle,
        survivors,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="post_failover_half_return",
    )
    post_failover_record = store.read_account(new_owner, account_key)
    require(post_failover_record.free_pool == 15, "free pool rose before verified return")
    require(post_failover_record.grants["grant-1"].state == "returning")
    require(post_failover_record.grants["grant-1"].pending_return == 20)

    # Stale former holder (epoch 1) cannot spend returned rights after failover.
    try:
        oracle.reserve("grant-1", "holder-sp-a", 1, "req-stale-after-return", 5, now_ms=t0 + 500)
    except StaleHolderError:
        cluster.journal.event("stale_holder_fenced", grant_id="grant-1", stale_epoch=1)
    else:
        raise AssertionError("stale former holder spent returned rights")

    # Complete verified return of 20 -> free pool rises to 35!
    _commit_transition(
        store,
        oracle,
        new_owner,
        account_key,
        "complete-return-grant-1",
        lambda o: o.complete_return("grant-1", 20),
    )
    require(oracle.free_pool() == 35, "free pool must rise to 35 after verified return")
    require(oracle.grant("grant-1").state == "closed")
    _verify_nodes_parity(
        store,
        oracle,
        survivors,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="after_verified_return",
    )

    # Step 4: Expire grant-2 while final report is missing -> uncertain 25 stays unavailable.
    t_expire = t0 + 30_000
    try:
        oracle.reserve("grant-2", "holder-us-b", 1, "req-expired", 1, now_ms=t_expire)
    except GrantExpiredError:
        cluster.journal.event("expired_spend_rejected", grant_id="grant-2", now_ms=t_expire)
    else:
        raise AssertionError("expired grant accepted new reservation")

    _commit_transition(
        store,
        oracle,
        new_owner,
        account_key,
        "expire-grant-2",
        lambda o: o.expire_without_final_report("grant-2", now_ms=t_expire),
    )
    require(oracle.grant("grant-2").state == "expired_unreconciled")
    require(oracle.grant("grant-2").uncertain_amount == 25)
    require(oracle.free_pool() == 35, "expiry must not release uncertain 25 into free_pool")

    # Refresh directory at t_expire and confirm a grant of 36 is still rejected (uncertain 25 locked).
    directory.fetch(ORG_ID, now_ms=t_expire)
    try:
        oracle.issue_grant(
            "grant-4-overcap-after-expiry",
            HOME_REGION,
            "holder-sp-d",
            36,
            expires_at_ms=t_expire + 60_000,
            now_ms=t_expire,
        )
    except CapExceededError:
        cluster.journal.event("uncertain_amount_held_unavailable", attempted=36, free_pool=35)
    else:
        raise AssertionError("uncertain expired amount leaked into free_pool")

    _verify_nodes_parity(
        store,
        oracle,
        survivors,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="after_expiry",
    )

    # Step 5: Rejoin former owner, verify cluster-wide parity, restart + standalone disk audit.
    cluster.start(owner)
    cluster.converge()
    _verify_nodes_parity(
        store,
        oracle,
        NODES,
        account_key,
        control_key=control_key,
        control_oracle=control_oracle,
        journal=cluster.journal,
        stage="after_rejoin",
    )

    for node in NODES:
        cluster.stop(node)
    for node in NODES:
        cluster.start(node, standalone=True)
        wait("standalone ready", lambda n=node: clients[n].health_ready())
        persisted = store.read_account(node, account_key)
        oracle.verify_persisted_account(persisted)
        control_disk = store.read_account(node, control_key)
        control_oracle.verify_persisted_account(control_disk)
        cluster.journal.check(
            [(account_key, persisted.to_json()), (control_key, control_disk.to_json())]
        )
        cluster.journal.event(
            "standalone_disk_verified",
            node=node,
            version=persisted.version,
            free_pool=persisted.free_pool,
            settled_total=persisted.settled_total,
        )
        cluster.stop(node)

    negative_controls = CreditsEscrowOracle.verify_negative_controls()
    journal_controls = cluster.journal.verify_negative_controls(
        [
            (account_key, oracle.account().to_json()),
            (control_key, control_oracle.account().to_json()),
        ]
    )
    final = oracle.account()
    return {
        "epochs": {
            "before": {rid: span["ownership_epoch"]},
            "after": {rid: promoted["ownership_epoch"]},
        },
        "recovery_ms": recovery_ms,
        "metrics": {
            "org_id": final.org_id,
            "billing_window": final.billing_window,
            "cap": final.cap,
            "settled_total": final.settled_total,
            "free_pool": final.free_pool,
            "outstanding_rights": final.outstanding_rights(),
            "uncertain_total": sum(g.uncertain_amount for g in final.grants.values()),
            "final_version": final.version,
            "negative_controls": negative_controls,
            "journal_negative_controls": journal_controls,
        },
    }


def run_workload_credits(binary, root, *, seed=None, commit=None):
    scenario_name = "workload_credits.escrow"
    with ExitStack() as stack:
        cluster = Cluster(
            binary,
            root,
            stack,
            cluster_id="workload-credits",
            table=CREDITS_TABLE,
        )
        try:
            outcome = credits_escrow_workload(cluster)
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
            bundle.write(root / "evidence.json")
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
        bundle.write(root / "evidence.json")
        return bundle


SCENARIOS = (
    Scenario(
        name="workload_credits.escrow",
        suite="workload_credits",
        case="escrow",
        description=(
            "ADR 0089 AI credits bounded-counter escrow: cap enforcement, "
            "idempotent settlement, mid-return owner loss failover, and expiry fencing"
        ),
        fn=run_workload_credits,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
