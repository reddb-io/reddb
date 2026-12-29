"""Fast offline unit tests for ADR 0089 AI credits escrow oracle & workload discovery."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

_CHAOS_DIR = Path(__file__).resolve().parent
if str(_CHAOS_DIR) not in sys.path:
    sys.path.insert(0, str(_CHAOS_DIR))

from harness.journal import Journal
from harness.runner import discover_scenarios, select_scenarios
from oracles.credits_oracle import (
    AllocationRecord,
    CapExceededError,
    ConflictingSettlementError,
    CreditsEscrowOracle,
    DirectoryEntry,
    GrantConflictError,
    GrantExpiredError,
    GrantStateError,
    InsufficientGrantBalanceError,
    InvalidAmountError,
    InvariantViolationError,
    OptimisticCasError,
    ReservationConflictError,
    ReservationNotFoundError,
    StaleDirectoryError,
    StaleHolderError,
    VersionedAccountDirectory,
)
import qualify
from scenarios.workload_credits import ClusterAllocationStore


class CreditsEscrowOracleTest(unittest.TestCase):
    def test_adr0089_exact_arithmetic_and_failover_fencing(self):
        t0 = 1_000_000
        oracle = CreditsEscrowOracle(
            org_id="org-sp",
            billing_window="2026-12",
            cap=100,
        )
        self.assertEqual(oracle.free_pool(), 100)
        self.assertEqual(oracle.account().version, 0)

        # Issue disjoint grants of 60 and 25 -> 15 free.
        g1 = oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=t0 + 60_000)
        g2 = oracle.issue_grant("g2", "us-east-1", "holder-b", 25, expires_at_ms=t0 + 30_000)
        self.assertEqual(g1.holder_epoch, 1)
        self.assertEqual(g2.holder_epoch, 1)
        self.assertEqual(oracle.free_pool(), 15)
        self.assertEqual(oracle.account().version, 2)

        # Idempotent re-issuance of g1 does not double-allocate or bump version.
        same_g1 = oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=t0 + 60_000)
        self.assertIs(same_g1, g1)
        self.assertEqual(oracle.free_pool(), 15)
        self.assertEqual(oracle.account().version, 2)

        # Conflicting re-issuance of g1 must fail.
        with self.assertRaises(GrantConflictError):
            oracle.issue_grant("g1", "sa-east-1", "holder-a", 50, expires_at_ms=t0 + 60_000)

        # Reject new grant of 16 when only 15 remain free.
        with self.assertRaises(CapExceededError):
            oracle.issue_grant("g3", "eu-west-1", "holder-c", 16, expires_at_ms=t0 + 60_000)
        self.assertEqual(oracle.free_pool(), 15)

        # Reserve max_charge 50, settle actual_charge 40 -> 20 remaining locally, free STILL 15.
        oracle.reserve("g1", "holder-a", 1, "req-1", 50, now_ms=t0 + 100)
        self.assertEqual(oracle.grant("g1").remaining_spendable(), 10)
        # Idempotent duplicate reserve with same max_charge is a no-op; conflicting fails.
        ver_after_reserve = oracle.account().version
        oracle.reserve("g1", "holder-a", 1, "req-1", 50, now_ms=t0 + 100)
        self.assertEqual(oracle.account().version, ver_after_reserve)
        with self.assertRaises(ReservationConflictError):
            oracle.reserve("g1", "holder-a", 1, "req-1", 55, now_ms=t0 + 100)

        # Settling more than reserved max_charge must fail.
        with self.assertRaises(InvalidAmountError):
            oracle.settle("g1", "holder-a", 1, "req-1", 51)

        oracle.settle("g1", "holder-a", 1, "req-1", 40)
        self.assertEqual(oracle.grant("g1").settled, 40)
        self.assertEqual(oracle.grant("g1").remaining_spendable(), 20)
        self.assertEqual(oracle.account().settled_total, 40)
        self.assertEqual(oracle.free_pool(), 15)

        # Duplicate settle with identical actual_charge is idempotent (zero double charge).
        ver_after_settle = oracle.account().version
        oracle.settle("g1", "holder-a", 1, "req-1", 40)
        self.assertEqual(oracle.account().version, ver_after_settle)
        self.assertEqual(oracle.grant("g1").settled, 40)
        self.assertEqual(oracle.account().settled_total, 40)
        self.assertEqual(oracle.free_pool(), 15)

        # Duplicate settle with different actual_charge raises ConflictingSettlementError.
        with self.assertRaises(ConflictingSettlementError):
            oracle.settle("g1", "holder-a", 1, "req-1", 41)
        with self.assertRaises(ConflictingSettlementError):
            oracle.settle("g1", "holder-a", 1, "req-1", 39)

        # Settling an unknown request fails.
        with self.assertRaises(ReservationNotFoundError):
            oracle.settle("g1", "holder-a", 1, "req-missing", 5)

        # Half-completed return: fences holder_epoch (1 -> 2) and DOES NOT increase free_pool.
        oracle.begin_return("g1", "holder-a", 1, 20)
        self.assertEqual(oracle.grant("g1").state, "returning")
        self.assertEqual(oracle.grant("g1").holder_epoch, 2)
        self.assertEqual(oracle.grant("g1").pending_return, 20)
        self.assertEqual(oracle.grant("g1").remaining_spendable(), 0)
        self.assertEqual(oracle.free_pool(), 15)

        # Stale former holder (epoch 1) is fenced from reserving, settling, or returning.
        with self.assertRaises(StaleHolderError):
            oracle.reserve("g1", "holder-a", 1, "req-stale", 1, now_ms=t0 + 200)
        with self.assertRaises(StaleHolderError):
            oracle.settle("g1", "holder-a", 1, "req-1", 40)
        with self.assertRaises(StaleHolderError):
            oracle.begin_return("g1", "holder-a", 1, 5)
        # Even at the new epoch, a returning grant cannot accept new reservations.
        with self.assertRaises(GrantStateError):
            oracle.reserve("g1", "holder-a", 2, "req-during-return", 1, now_ms=t0 + 200)

        # Verified return of 20 closes g1 and raises free_pool to 35.
        oracle.complete_return("g1", 20)
        self.assertEqual(oracle.grant("g1").state, "closed")
        self.assertEqual(oracle.grant("g1").allocated, 40)
        self.assertEqual(oracle.grant("g1").pending_return, 0)
        self.assertEqual(oracle.free_pool(), 35)

        # Replaying complete_return on a closed grant must fail (cannot double-credit pool).
        with self.assertRaises(GrantStateError):
            oracle.complete_return("g1", 20)

    def test_expiry_stops_spending_and_holds_uncertain_until_reconciled(self):
        t0 = 2_000_000
        oracle = CreditsEscrowOracle(org_id="org-exp", billing_window="2026-12", cap=100)
        oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=t0 + 60_000)
        oracle.issue_grant("g2", "us-east-1", "holder-b", 25, expires_at_ms=t0 + 30_000)
        oracle.reserve("g1", "holder-a", 1, "req-1", 40, now_ms=t0 + 100)
        oracle.settle("g1", "holder-a", 1, "req-1", 40)
        oracle.begin_return("g1", "holder-a", 1, 20)
        oracle.complete_return("g1", 20)
        self.assertEqual(oracle.free_pool(), 35)

        # Reserve 10 on g2 before expiry, then let g2 expire without a final report.
        oracle.reserve("g2", "holder-b", 1, "req-g2-inflight", 10, now_ms=t0 + 10_000)

        # Cannot expire before expires_at_ms.
        with self.assertRaises(GrantStateError):
            oracle.expire_without_final_report("g2", now_ms=t0 + 29_999)

        # At exact expires_at_ms boundary, new spending is rejected.
        with self.assertRaises(GrantExpiredError):
            oracle.reserve("g2", "holder-b", 1, "req-g2-late", 1, now_ms=t0 + 30_000)

        # Expire without final report -> uncertain_amount=25 stays locked, free_pool STILL 35!
        oracle.expire_without_final_report("g2", now_ms=t0 + 30_000)
        self.assertEqual(oracle.grant("g2").state, "expired_unreconciled")
        self.assertEqual(oracle.grant("g2").holder_epoch, 2)
        self.assertEqual(oracle.grant("g2").uncertain_amount, 25)
        self.assertEqual(oracle.free_pool(), 35)

        # Idempotent repeat of expire_without_final_report is a no-op.
        ver = oracle.account().version
        oracle.expire_without_final_report("g2", now_ms=t0 + 31_000)
        self.assertEqual(oracle.account().version, ver)

        # Cannot issue grant of 36 because uncertain 25 is NOT in free_pool.
        with self.assertRaises(CapExceededError):
            oracle.issue_grant("g3", "sa-east-1", "holder-a", 36, expires_at_ms=t0 + 90_000)

        # Former holder cannot spend at either old epoch (StaleHolderError) or new epoch (GrantExpiredError).
        with self.assertRaises(StaleHolderError):
            oracle.reserve("g2", "holder-b", 1, "req-after", 1, now_ms=t0 + 31_000)
        with self.assertRaises(GrantExpiredError):
            oracle.reserve("g2", "holder-b", 2, "req-after", 1, now_ms=t0 + 31_000)

        # Reconciliation cannot exceed uncertain_amount.
        with self.assertRaises(InvalidAmountError):
            oracle.reconcile_expired_grant("g2", 26)

        # Reconcile with actual delta=7 -> verified unused 18 released -> free_pool rises to 53!
        oracle.reconcile_expired_grant("g2", 7)
        self.assertEqual(oracle.grant("g2").state, "closed")
        self.assertEqual(oracle.grant("g2").settled, 7)
        self.assertEqual(oracle.grant("g2").allocated, 7)
        self.assertEqual(oracle.grant("g2").uncertain_amount, 0)
        self.assertEqual(oracle.account().settled_total, 47)
        self.assertEqual(oracle.free_pool(), 53)

        # Reconciling again fails cleanly.
        with self.assertRaises(GrantStateError):
            oracle.reconcile_expired_grant("g2", 0)

    def test_zero_charge_settlement_partial_return_and_cas_version_guard(self):
        t0 = 3_000_000
        oracle = CreditsEscrowOracle(org_id="org-edge", billing_window="2026-12", cap=50)
        oracle.issue_grant("g1", "sa-east-1", "holder-a", 30, expires_at_ms=t0 + 60_000)

        # Zero-charge settlement releases full reservation back to grant's local pool.
        oracle.reserve("g1", "holder-a", 1, "req-cancel", 20, now_ms=t0 + 100)
        self.assertEqual(oracle.grant("g1").remaining_spendable(), 10)
        oracle.settle("g1", "holder-a", 1, "req-cancel", 0)
        self.assertEqual(oracle.grant("g1").remaining_spendable(), 30)
        self.assertEqual(oracle.account().settled_total, 0)

        # Cannot return more than remaining unreserved balance.
        oracle.reserve("g1", "holder-a", 1, "req-active", 10, now_ms=t0 + 200)
        with self.assertRaises(InsufficientGrantBalanceError):
            oracle.begin_return("g1", "holder-a", 1, 21)

        # Partial return of 10 fences epoch 1 -> 2, leaves grant active at epoch 2 once completed.
        oracle.begin_return("g1", "holder-a", 1, 10)
        oracle.complete_return("g1", 10)
        self.assertEqual(oracle.grant("g1").state, "active")
        self.assertEqual(oracle.grant("g1").holder_epoch, 2)
        self.assertEqual(oracle.grant("g1").allocated, 20)
        self.assertEqual(oracle.free_pool(), 30)

        # Optimistic CAS expected_version mismatch rejects stale transitions.
        with self.assertRaises(OptimisticCasError):
            oracle.settle("g1", "holder-a", 2, "req-active", 10, expected_version=0)

        # Settle at new epoch 2 with exact current version succeeds.
        oracle.settle(
            "g1",
            "holder-a",
            2,
            "req-active",
            10,
            expected_version=oracle.account().version,
        )
        self.assertEqual(oracle.account().settled_total, 10)

    def test_versioned_directory_freshness_rejects_stale_grant_authorization(self):
        t0 = 4_000_000
        directory = VersionedAccountDirectory(max_freshness_ms=2_000)
        directory.register_account("org-sp", "sa-east-1", version=1)

        oracle = CreditsEscrowOracle(
            org_id="org-sp",
            billing_window="2026-12",
            cap=100,
            directory=directory,
        )

        # No cached entry -> rejected.
        with self.assertRaises(StaleDirectoryError):
            oracle.issue_grant("g1", "sa-east-1", "holder-a", 20, t0 + 60_000, now_ms=t0)

        # Fresh fetch authorizes grant within max_freshness_ms (inclusive boundary).
        directory.fetch("org-sp", now_ms=t0)
        oracle.issue_grant("g1", "sa-east-1", "holder-a", 20, t0 + 60_000, now_ms=t0 + 2_000)
        self.assertEqual(oracle.free_pool(), 80)

        # 1 ms past max_freshness_ms -> rejected with StaleDirectoryError!
        with self.assertRaises(StaleDirectoryError):
            oracle.issue_grant("g2", "sa-east-1", "holder-a", 20, t0 + 60_000, now_ms=t0 + 2_001)
        self.assertEqual(oracle.free_pool(), 80)

        # Account home moves -> authoritative version bumps -> old cached read is stale even if recent!
        directory.fetch("org-sp", now_ms=t0 + 2_500)
        directory.update_home("org-sp", "us-east-1")
        with self.assertRaises(StaleDirectoryError):
            oracle.issue_grant("g2", "us-east-1", "holder-b", 20, t0 + 60_000, now_ms=t0 + 2_600)

        # Explicit stale cached entry with future timestamp is also rejected.
        directory.put_cached(
            DirectoryEntry("org-sp", "us-east-1", directory_version=2, fetched_at_ms=t0 + 9_000)
        )
        with self.assertRaises(StaleDirectoryError):
            oracle.issue_grant("g2", "us-east-1", "holder-b", 20, t0 + 60_000, now_ms=t0 + 3_000)

        # Refresh from authoritative directory restores authorization.
        refreshed = directory.fetch("org-sp", now_ms=t0 + 3_000)
        self.assertEqual(refreshed.home_region, "us-east-1")
        self.assertEqual(refreshed.directory_version, 2)
        oracle.issue_grant("g2", "us-east-1", "holder-b", 20, t0 + 60_000, now_ms=t0 + 3_100)
        self.assertEqual(oracle.free_pool(), 60)

    def test_negative_controls_and_persisted_parity_checks(self):
        results = CreditsEscrowOracle.verify_negative_controls()
        expected_controls = {
            "double_settled_request",
            "over_cap_grant",
            "prematurely_credited_return",
            "expired_grant_credited_to_free_pool",
            "holder_epoch_regression",
            "negative_grant_balance",
        }
        self.assertEqual(set(results.keys()), expected_controls)
        self.assertTrue(all(results.values()))

        # Round-trip JSON persistence parity check catches tampered storage payloads.
        oracle = CreditsEscrowOracle(org_id="org-ser", billing_window="2026-12", cap=100)
        oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=60_000)
        persisted = AllocationRecord.from_json(oracle.account().to_json())
        oracle.verify_persisted_account(persisted)

        tampered = AllocationRecord.from_json(oracle.account().to_json())
        tampered.free_pool = 55
        with self.assertRaises(InvariantViolationError):
            oracle.verify_persisted_account(tampered)

    def test_cluster_allocation_store_sql_cas_protocol_offline(self):
        """Exercise ClusterAllocationStore SQL INSERT/UPDATE-CAS/SELECT against an in-memory mock."""
        rows: dict[int, tuple[int, str]] = {}

        class _MockNodeClient:
            def sql(self, query: str):
                ins = re.match(
                    r"^INSERT INTO credit_allocations \(id, version, payload\) "
                    r"VALUES \((\d+), (\d+), '(.*)'\) ON CONFLICT \(id\) DO NOTHING$",
                    query,
                )
                if ins:
                    key, ver, payload = int(ins.group(1)), int(ins.group(2)), ins.group(3).replace("''", "'")
                    if key in rows:
                        return {"ok": True, "affected_rows": 0, "result": {"records": []}}
                    rows[key] = (ver, payload)
                    return {"ok": True, "affected_rows": 1, "result": {"records": []}}

                upd = re.match(
                    r"^UPDATE credit_allocations SET version = (\d+), payload = '(.*)' "
                    r"WHERE id = (\d+) AND version = (\d+) RETURNING id, version$",
                    query,
                )
                if upd:
                    next_ver = int(upd.group(1))
                    payload = upd.group(2).replace("''", "'")
                    key = int(upd.group(3))
                    exp_ver = int(upd.group(4))
                    cur = rows.get(key)
                    if cur is None or cur[0] != exp_ver:
                        return {"ok": True, "affected_rows": 0, "result": {"records": []}}
                    rows[key] = (next_ver, payload)
                    return {
                        "ok": True,
                        "affected_rows": 1,
                        "result": {"records": [{"values": {"id": key, "version": next_ver}}]},
                    }

                sel = re.match(
                    r"^SELECT id, version, payload FROM credit_allocations WHERE id = (\d+)$",
                    query,
                )
                if sel:
                    key = int(sel.group(1))
                    cur = rows.get(key)
                    if cur is None:
                        return {"ok": True, "result": {"records": []}}
                    return {
                        "ok": True,
                        "result": {
                            "records": [
                                {"values": {"id": key, "version": cur[0], "payload": cur[1]}}
                            ]
                        },
                    }
                raise AssertionError(f"unexpected SQL: {query}")

        with tempfile.TemporaryDirectory() as tmp:
            journal = Journal(Path(tmp) / "client.jsonl")
            store = ClusterAllocationStore({"node-1": _MockNodeClient()}, journal=journal)
            oracle = CreditsEscrowOracle(org_id="org-mock", billing_window="2026-12", cap=100)
            store.insert_initial("node-1", 42, oracle.account(), op_id="init")

            oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=60_000)
            self.assertTrue(
                store.cas_update("node-1", 42, 0, oracle.account(), op_id="cas-1")
            )
            self.assertFalse(
                store.cas_update(
                    "node-1", 42, 0, oracle.account(), op_id="cas-stale", expect_conflict=True
                )
            )
            loaded = store.read_account("node-1", 42)
            oracle.verify_persisted_account(loaded)
            journal.check([(42, loaded.to_json())])


class CreditsScenarioDiscoveryTest(unittest.TestCase):
    def test_qualify_discovers_workload_credits_without_affecting_step01_or_ci(self):
        scenarios = discover_scenarios()
        names = [s.name for s in scenarios]
        self.assertIn("workload_credits.escrow", names)

        step01 = select_scenarios(scenarios, suites=["step01"])
        self.assertEqual([s.name for s in step01], ["step01.old", "step01.blank", "step01.partition"])
        self.assertTrue(all(s.ci for s in step01))

        credits_suite = select_scenarios(scenarios, suites=["workload_credits"])
        self.assertEqual([s.name for s in credits_suite], ["workload_credits.escrow"])
        self.assertFalse(credits_suite[0].ci)

        ci_selected = select_scenarios(scenarios, ci_only=True)
        self.assertNotIn("workload_credits.escrow", [s.name for s in ci_selected])

        plain_buf = io.StringIO()
        with redirect_stdout(plain_buf):
            rc = qualify.main(["--list"])
        self.assertEqual(rc, 0)
        plain_out = plain_buf.getvalue()
        self.assertIn("workload_credits.escrow", plain_out)
        self.assertIn("step01.old", plain_out)

        json_buf = io.StringIO()
        with redirect_stdout(json_buf):
            rc_json = qualify.main(["--list", "--json", "--suite", "workload_credits"])
        self.assertEqual(rc_json, 0)
        parsed = json.loads(json_buf.getvalue())
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["name"], "workload_credits.escrow")
        self.assertEqual(parsed[0]["suite"], "workload_credits")
        self.assertFalse(parsed[0]["ci"])


if __name__ == "__main__":
    unittest.main()
