from contextlib import ExitStack
import json
from pathlib import Path
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unittest

_CHAOS_DIR = Path(__file__).resolve().parent
if str(_CHAOS_DIR) not in sys.path:
    sys.path.insert(0, str(_CHAOS_DIR))

from harness.cluster import Cluster, NodeSpec
from harness.journal import (
    EVIDENCE_SCHEMA_VERSION,
    REQUIRED_EVIDENCE_FIELDS,
    EvidenceBundle,
    Journal,
    compute_latency_percentiles,
)
from harness.relay import Relay
from harness.runner import (
    FileLock,
    LockTimeoutError,
    discover_scenarios,
    select_scenarios,
)
import owner_loss


QUALIFY_PY = _CHAOS_DIR / "qualify.py"
OWNER_LOSS_PY = _CHAOS_DIR / "owner_loss.py"


class _EchoHandler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            while True:
                data = self.request.recv(4096)
                if not data:
                    return
                with self.server.lock:
                    self.server.received.append(data)
                    self.server.got_data.set()
                self.request.sendall(data)
        except OSError:
            return


class _EchoServer(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self):
        self.lock = threading.Lock()
        self.received = []
        self.got_data = threading.Event()
        super().__init__(("127.0.0.1", 0), _EchoHandler)
        threading.Thread(target=self.serve_forever, args=(0.05,), daemon=True).start()

    def close(self):
        self.shutdown()
        self.server_close()


class ScenarioDiscoveryTest(unittest.TestCase):
    def test_discovers_step01_scenarios(self):
        scenarios = discover_scenarios()
        step01 = [s for s in scenarios if s.suite == "step01"]
        names = [s.name for s in step01]
        self.assertEqual(names, ["step01.old", "step01.blank", "step01.partition"])
        for s in step01:
            self.assertEqual(s.suite, "step01")
            self.assertTrue(s.ci)
        ci_scenarios = [s for s in scenarios if s.ci]
        self.assertEqual([s.name for s in ci_scenarios], ["step01.old", "step01.blank", "step01.partition"])

    def test_qualify_cli_list_plain_and_json(self):
        proc = subprocess.run(
            [sys.executable, "-B", str(QUALIFY_PY), "--list"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        for expected in ("step01.old", "step01.blank", "step01.partition"):
            self.assertIn(expected, proc.stdout)

        proc_json = subprocess.run(
            [sys.executable, "-B", str(QUALIFY_PY), "--list", "--json", "--suite", "step01"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc_json.returncode, 0, proc_json.stderr)
        parsed = json.loads(proc_json.stdout)
        self.assertEqual(
            [item["name"] for item in parsed],
            ["step01.old", "step01.blank", "step01.partition"],
        )

    def test_auto_discovers_step_and_workload_modules_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "step02_demo.py").write_text(
                "from harness.runner import Scenario\n"
                "SCENARIOS = (Scenario('step02.join', 'step02', 'join', 'Join demo', lambda *a, **k: None, ci=True),)\n",
                encoding="utf-8",
            )
            (root / "workload_credits.py").write_text(
                "from harness.runner import Scenario\n"
                "SCENARIOS = (Scenario('workload.credits', 'workload', 'credits', 'Credits cap', lambda *a, **k: None, ci=False),)\n",
                encoding="utf-8",
            )
            (root / "helper_ignored.py").write_text("raise RuntimeError('should not be imported')\n", encoding="utf-8")
            (root / "_private_ignored.py").write_text("raise RuntimeError('should not be imported')\n", encoding="utf-8")

            discovered = discover_scenarios(root)
            self.assertEqual([s.name for s in discovered], ["step02.join", "workload.credits"])
            ci_only = select_scenarios(discovered, ci_only=True)
            self.assertEqual([s.name for s in ci_only], ["step02.join"])
            by_suite = select_scenarios(discovered, suites=["workload"])
            self.assertEqual([s.name for s in by_suite], ["workload.credits"])
            with self.assertRaises(ValueError):
                select_scenarios(discovered, suites=["nonexistent"])

    def test_owner_loss_shim_exports_and_help(self):
        for symbol in ("Cluster", "Relay", "ServerError", "owner_loss", "partition", "main", "NODES", "TABLE", "HOST"):
            self.assertTrue(hasattr(owner_loss, symbol), symbol)
        proc = subprocess.run(
            [sys.executable, "-B", str(OWNER_LOSS_PY), "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("--case", proc.stdout)
        self.assertIn("partition", proc.stdout)


class HarnessJournalTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.journal = Journal(self.root / "client.jsonl")

    def test_crud_outcomes_and_uncertain_agreement(self):
        self.journal.record(1, "v1", "ack", op_id="op-1", kind="insert", latency_ms=4.5)
        self.journal.record(2, "v2", "ack", op_id="op-2", kind="insert", latency_ms=6.0)
        self.journal.record(3, "v3", "rejected", op_id="op-3", kind="insert", latency_ms=2.0)
        self.journal.record(1, "v1-next", "ack", op_id="op-4", kind="update", latency_ms=7.5)
        self.journal.record(1, "v1-rejected", "rejected", op_id="op-5", kind="update", latency_ms=3.0)
        self.journal.record(2, "v2-maybe", "uncertain", op_id="op-6", kind="update", latency_ms=11.0)
        self.journal.record(4, "v4", "ack", op_id="op-7", kind="insert", latency_ms=5.0)
        self.journal.record(4, None, "ack", op_id="op-8", kind="delete", latency_ms=4.0)

        valid = [(1, "v1-next"), (2, "v2-maybe")]
        resolved = self.journal.check(valid)
        self.assertEqual(resolved[2], "v2-maybe")

        # Another replica claiming the older value for key 2 must fail agreement.
        with self.assertRaises(AssertionError):
            self.journal.check([(1, "v1-next"), (2, "v2")])
        # Deleted key 4 reappearing must fail.
        with self.assertRaises(AssertionError):
            self.journal.check(valid + [(4, "v4")])
        # Rejected update or rejected insert must fail.
        with self.assertRaises(AssertionError):
            self.journal.check([(1, "v1-rejected"), (2, "v2-maybe")])
        with self.assertRaises(AssertionError):
            self.journal.check(valid + [(3, "v3")])

    def test_negative_controls_detect_missing_duplicate_and_altered_rows(self):
        self.journal.record(10, "alpha", "ack", latency_ms=5.0)
        self.journal.record(20, "beta", "ack", latency_ms=9.0)
        self.journal.record(30, "gamma", "rejected", latency_ms=1.5)
        self.journal.record(40, "delta", "uncertain", latency_ms=12.0)

        valid = [(10, "alpha"), (20, "beta")]
        controls = self.journal.verify_negative_controls(valid)
        self.assertEqual(
            set(controls.keys()),
            {"missing_row", "altered_value", "duplicate_row", "phantom_row", "rejected_resurrected"},
        )
        self.assertTrue(all(controls.values()))
        # verify_negative_controls must not mutate observed state.
        self.assertEqual(self.journal.observed, {})

        # A broken checker that silently accepts corrupt output must fail verify_negative_controls.
        class BrokenJournal(Journal):
            def check(self, rows, *, record_observed=True):
                return {}

        broken = BrokenJournal(self.root / "broken.jsonl")
        broken.record(10, "alpha", "ack")
        with self.assertRaises(AssertionError):
            broken.verify_negative_controls([(10, "alpha")])

    def test_evidence_bundle_schema_and_latency_percentiles(self):
        empty = compute_latency_percentiles([])
        self.assertEqual(empty["count"], 0)
        self.assertIsNone(empty["p50_ms"])

        stats = compute_latency_percentiles([10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0])
        self.assertEqual(stats["count"], 10)
        self.assertEqual(stats["min_ms"], 10.0)
        self.assertEqual(stats["p50_ms"], 50.0)
        self.assertEqual(stats["p95_ms"], 100.0)
        self.assertEqual(stats["p99_ms"], 100.0)
        self.assertEqual(stats["max_ms"], 100.0)

        self.journal.record(1, "one", "ack", latency_ms=12.5)
        self.journal.record(2, "two", "rejected", latency_ms=4.0)
        self.journal.event("owner lost", owner="node-1")

        bundle = EvidenceBundle.from_journal(
            "step01.old",
            self.journal,
            passed=True,
            topology={"nodes": ["node-1", "node-2", "node-3"], "replication_factor": 3},
            policy={"commit_policy": "quorum"},
            commit="deadbeef",
            seed=42,
            epochs={"before": {"r1": 1}, "after": {"r1": 2}},
            recovery_ms=325.4,
        )
        out_path = bundle.write(self.root / "evidence.json")
        loaded = json.loads(out_path.read_text(encoding="utf-8"))
        for field_name in REQUIRED_EVIDENCE_FIELDS:
            self.assertIn(field_name, loaded)
        self.assertEqual(loaded["schema_version"], EVIDENCE_SCHEMA_VERSION)
        self.assertEqual(loaded["scenario"], "step01.old")
        self.assertTrue(loaded["passed"])
        self.assertEqual(loaded["commit"], "deadbeef")
        self.assertEqual(loaded["seed"], 42)
        self.assertEqual(loaded["epochs"], {"before": {"r1": 1}, "after": {"r1": 2}})
        self.assertEqual(loaded["recovery_ms"], 325.4)
        self.assertEqual(loaded["latencies"]["count"], 2)
        self.assertEqual(loaded["operations"]["ack"], 1)
        self.assertEqual(loaded["operations"]["rejected"], 1)
        self.assertEqual(len(loaded["fault_timeline"]), 1)


class RelayTest(unittest.TestCase):
    def setUp(self):
        self.echo = _EchoServer()
        self.addCleanup(self.echo.close)
        self.relay = Relay(self.echo.server_address[1])
        self.addCleanup(self.relay.close)
        self.relay_addr = self.relay.server_address

    def _roundtrip(self, payload, timeout=2.0):
        with socket.create_connection(self.relay_addr, timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(payload)
            return sock.recv(len(payload))

    def test_delay_hook_adds_latency_and_resets_cleanly(self):
        self.assertEqual(self._roundtrip(b"ping"), b"ping")
        self.relay.set_delay(80)
        started = time.monotonic()
        reply = self._roundtrip(b"slow-ping")
        elapsed = time.monotonic() - started
        self.assertEqual(reply, b"slow-ping")
        # Both request and reply traverse the relay (2 * 80ms), allow generous timer margin.
        self.assertGreaterEqual(elapsed, 0.08)

        self.relay.set_delay(0)
        self.assertEqual(self._roundtrip(b"fast-again"), b"fast-again")

    def test_drop_replies_delivers_request_upstream_but_withholds_reply(self):
        self.echo.got_data.clear()
        self.relay.set_drop_replies(True)
        with socket.create_connection(self.relay_addr, timeout=2.0) as sock:
            sock.settimeout(0.25)
            sock.sendall(b"commit-me")
            self.assertTrue(self.echo.got_data.wait(timeout=2.0))
            with self.assertRaises(socket.timeout):
                sock.recv(64)
        self.assertIn(b"commit-me", self.echo.received)
        self.assertGreater(self.relay.dropped_reply_bytes, 0)

        self.relay.heal()
        self.assertEqual(self._roundtrip(b"healed"), b"healed")

    def test_cut_breaks_existing_and_new_connections_until_healed(self):
        with socket.create_connection(self.relay_addr, timeout=2.0) as sock:
            sock.settimeout(1.0)
            sock.sendall(b"before-cut")
            self.assertEqual(sock.recv(64), b"before-cut")

            self.relay.cut()
            try:
                sock.sendall(b"after-cut")
                data = sock.recv(64)
                self.assertEqual(data, b"")
            except OSError:
                pass

        # New connections while cut must close immediately without echoing.
        with socket.create_connection(self.relay_addr, timeout=2.0) as fresh:
            fresh.settimeout(1.0)
            try:
                fresh.sendall(b"blocked")
                data = fresh.recv(64)
                self.assertEqual(data, b"")
            except OSError:
                pass

        self.relay.heal()
        self.assertEqual(self._roundtrip(b"after-heal"), b"after-heal")

    def test_pause_and_resume(self):
        self.relay.pause()
        result = []

        def worker():
            result.append(self._roundtrip(b"paused-msg", timeout=3.0))

        thread = threading.Thread(target=worker)
        thread.start()
        time.sleep(0.1)
        self.assertEqual(result, [])
        self.relay.resume()
        thread.join(timeout=3.0)
        self.assertEqual(result, [b"paused-msg"])


class FileLockTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.lock_path = Path(temp.name) / "chaos.lock"

    def test_nonblocking_and_timeout_contention_within_process(self):
        first = FileLock(self.lock_path)
        second = FileLock(self.lock_path, timeout=0)
        with first:
            self.assertFalse(second.acquire(blocking=False))
            with self.assertRaises(LockTimeoutError):
                with second:
                    pass
        with second:
            pass

    def test_cross_process_lock_blocks_and_releases(self):
        holder_code = (
            "import sys\n"
            f"sys.path.insert(0, {str(_CHAOS_DIR)!r})\n"
            "from harness.runner import FileLock\n"
            f"with FileLock({str(self.lock_path)!r}):\n"
            "    print('LOCKED', flush=True)\n"
            "    sys.stdin.readline()\n"
        )
        with subprocess.Popen(
            [sys.executable, "-B", "-c", holder_code],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        ) as child:
            try:
                ready = child.stdout.readline().strip()
                self.assertEqual(ready, "LOCKED")

                contender = FileLock(self.lock_path, timeout=0.15, poll_interval=0.02)
                with self.assertRaises(LockTimeoutError):
                    with contender:
                        pass

                child.stdin.write("release\n")
                child.stdin.flush()
                child.stdin.close()
                self.assertEqual(child.wait(timeout=5), 0)

                with FileLock(self.lock_path, timeout=2.0, poll_interval=0.02):
                    pass
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)


class ClusterConfigTest(unittest.TestCase):
    def test_parameterized_nodes_regions_witnesses_and_handle_retention(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            specs = (
                NodeSpec("n1", failure_domain="az-a", region="us-east"),
                NodeSpec("n2", failure_domain="az-b", region="us-west"),
                NodeSpec("n3", failure_domain="az-c", region="eu-central", is_witness=True),
            )
            with ExitStack() as stack:
                cluster = Cluster(
                    Path(sys.executable),
                    root,
                    stack,
                    nodes=specs,
                    cluster_id="multi-region",
                    replication_factor=2,
                )
                self.assertEqual(cluster.nodes, ("n1", "n2", "n3"))
                self.assertEqual(cluster.data_nodes, ("n1", "n2"))
                self.assertEqual(cluster.witnesses, frozenset({"n3"}))
                self.assertEqual(cluster.failure_domains_env, "n1=az-a,n2=az-b,n3=az-c")
                self.assertEqual(cluster.regions, {"n1": "us-east", "n2": "us-west", "n3": "eu-central"})
                meta = cluster.topology_metadata()
                self.assertEqual(meta["replication_factor"], 2)
                self.assertEqual(meta["witnesses"], ["n3"])

                # Verify stop() keeps the handle tracked until wait() completes.
                class _FakeChild:
                    def __init__(self):
                        self.killed = False
                        self.waited = False

                    def poll(self):
                        return None if not self.waited else 0

                    def kill(self):
                        self.killed = True

                    def wait(self, timeout=None):
                        if not self.waited:
                            self.waited = True
                            raise subprocess.TimeoutExpired("fake", timeout)
                        return 0

                fake = _FakeChild()
                cluster.children["n1"] = fake
                with self.assertRaises(subprocess.TimeoutExpired):
                    cluster.stop("n1")
                self.assertTrue(fake.killed)
                self.assertIn("n1", cluster.children)
                cluster.stop("n1")
                self.assertNotIn("n1", cluster.children)


if __name__ == "__main__":
    unittest.main()
