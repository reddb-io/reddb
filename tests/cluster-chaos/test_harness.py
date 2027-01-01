from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import signal
import socket
import socketserver
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
_CHAOS_DIR = Path(__file__).resolve().parent
if str(_CHAOS_DIR) not in sys.path:
    sys.path.insert(0, str(_CHAOS_DIR))
from harness.cluster import (
    Cluster,
    NodeSpec,
    ProcessPauseUnsupportedError,
    supports_process_pause,
)
from harness.journal import (
    EVIDENCE_SCHEMA_VERSION,
    REQUIRED_EVIDENCE_FIELDS,
    EvidenceBundle,
    Journal,
    compute_latency_percentiles,
)
from harness.linearizability import (
    HistoryRecorder,
    LinearizabilityResult,
    Op,
    _precedes,
    _try_apply,
    check_linearizability,
)
from harness.relay import Relay
from harness.runner import (
    FileLock,
    LockTimeoutError,
    discover_scenarios,
    select_scenarios,
)
import owner_loss
import qualify
from scenarios import step02_process_pause_fencing, step04_mtls_rotation_and_rolling_upgrade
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
    def test_discovers_step02_and_step03_without_changing_ci_default(self):
        scenarios = discover_scenarios()
        names = [s.name for s in scenarios]
        self.assertIn("step02.pause_owner", names)
        self.assertIn("step03.linearizability_partition", names)
        step02 = select_scenarios(scenarios, suites=["step02"])
        self.assertEqual([s.name for s in step02], ["step02.pause_owner"])
        self.assertFalse(step02[0].ci)
        step03 = select_scenarios(scenarios, suites=["step03"])
        self.assertEqual([s.name for s in step03], ["step03.linearizability_partition"])
        self.assertFalse(step03[0].ci)
        ci_only = select_scenarios(scenarios, ci_only=True)
        self.assertEqual(
            [s.name for s in ci_only],
            ["step01.old", "step01.blank", "step01.partition"],
        )
        for suite, expected_name in (
            ("step02", "step02.pause_owner"),
            ("step03", "step03.linearizability_partition"),
        ):
            proc = subprocess.run(
                [sys.executable, "-B", str(QUALIFY_PY), "--list", "--json", "--suite", suite],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            parsed = json.loads(proc.stdout)
            self.assertEqual([item["name"] for item in parsed], [expected_name])
    def test_step02_returns_explicit_skip_bundle_when_sigstop_unsupported(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with mock.patch.object(
                step02_process_pause_fencing, "supports_process_pause", return_value=False
            ):
                bundle = step02_process_pause_fencing.run_step02_pause_owner(
                    Path(sys.executable), root, seed=7, commit="abc1234"
                )
            self.assertTrue(bundle.passed)
            self.assertTrue(bundle.metrics.get("skipped"))
            self.assertIn("SIGSTOP", bundle.metrics.get("skip_reason", ""))
            evidence = json.loads((root / "evidence.json").read_text(encoding="utf-8"))
            self.assertTrue(evidence["metrics"]["skipped"])
            if not supports_process_pause():
                out_dir = root / "qualify-out"
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        str(QUALIFY_PY),
                        str(sys.executable),
                        str(out_dir),
                        "--suite",
                        "step02",
                        "--no-lock",
                        "--json",
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                summary = json.loads((out_dir / "summary.json").read_text(encoding="utf-8"))
                self.assertEqual(len(summary["scenarios"]), 1)
                self.assertTrue(summary["scenarios"][0].get("skipped"))
                self.assertIn("SIGSTOP", summary["scenarios"][0].get("skip_reason", ""))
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
        with self.assertRaises(AssertionError):
            self.journal.check([(1, "v1-next"), (2, "v2")])
        with self.assertRaises(AssertionError):
            self.journal.check(valid + [(4, "v4")])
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
        self.assertEqual(self.journal.observed, {})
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
    def test_node_binaries_resolution_and_startup_override(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            default_bin = root / "red-v1"
            upgrade_bin = root / "red-v2"
            override_bin = root / "red-v3"
            with ExitStack() as stack:
                cluster = Cluster(
                    default_bin,
                    root,
                    stack,
                    nodes=("n1", "n2", "n3"),
                    node_binaries={"n2": upgrade_bin},
                )
                self.assertEqual(cluster.binary_for("n1"), default_bin)
                self.assertEqual(cluster.binary_for("n2"), upgrade_bin)
                self.assertEqual(cluster.binary_for("n3"), default_bin)
                meta = cluster.topology_metadata()
                self.assertEqual(meta["node_binaries"]["n2"], str(upgrade_bin))
                self.assertEqual(meta["node_binaries"]["n1"], str(default_bin))

                cluster.set_node_binary("n1", upgrade_bin)
                self.assertEqual(cluster.binary_for("n1"), upgrade_bin)
                cluster.set_node_binary("n1", None)
                self.assertEqual(cluster.binary_for("n1"), default_bin)

                spawned_cmds = []
                class _DummyProc:
                    def __init__(self, pid):
                        self.pid = pid
                    def poll(self):
                        return 0
                    def kill(self):
                        pass
                    def wait(self, timeout=None):
                        return 0
                def _fake_popen(args, **kwargs):
                    spawned_cmds.append(list(args))
                    return _DummyProc(1000 + len(spawned_cmds))
                with mock.patch("harness.cluster.subprocess.Popen", side_effect=_fake_popen):
                    cluster.start("n1")
                    cluster.start("n2")
                    cluster.start("n3", binary=override_bin)
                self.assertEqual(spawned_cmds[0][0], default_bin)
                self.assertEqual(spawned_cmds[1][0], upgrade_bin)
                self.assertEqual(spawned_cmds[2][0], override_bin)

            with ExitStack() as stack:
                with self.assertRaises(AssertionError):
                    Cluster(
                        default_bin,
                        root / "bad",
                        stack,
                        nodes=("n1", "n2"),
                        node_binaries={"n99": upgrade_bin},
                    )
    def test_pause_resume_unsupported_and_posix_cleanup_bookkeeping(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            class _SignalChild:
                def __init__(self, pid=4242):
                    self.pid = pid
                    self.events = []
                    self.alive = True
                def poll(self):
                    return None if self.alive else 0
                def send_signal(self, sig):
                    self.events.append(("signal", sig))
                def kill(self):
                    self.events.append(("kill",))
                    self.alive = False
                def wait(self, timeout=None):
                    self.events.append(("wait",))
                    self.alive = False
                    return 0

            # 1. Platform without SIGSTOP/SIGCONT raises ProcessPauseUnsupportedError (NotImplementedError).
            win_root = root / "win"
            win_root.mkdir()
            with ExitStack() as stack:
                cluster = Cluster(Path(sys.executable), win_root, stack, nodes=("n1", "n2"))
                cluster.children["n1"] = _SignalChild()
                with mock.patch("harness.cluster.supports_process_pause", return_value=False):
                    with self.assertRaises(ProcessPauseUnsupportedError) as ctx:
                        cluster.pause_process("n1")
                    self.assertIsInstance(ctx.exception, NotImplementedError)
                    with self.assertRaises(ProcessPauseUnsupportedError):
                        cluster.resume_process("n1")
                    # ignore_not_paused=True is safe when node was never paused.
                    cluster.resume_process("n1", ignore_not_paused=True)
                cluster.children.clear()

            # 2. POSIX pause/resume lifecycle + stop() always sends SIGCONT before kill().
            fake_stop = getattr(signal, "SIGSTOP", 19)
            fake_cont = getattr(signal, "SIGCONT", 18)
            posix_root = root / "posix"
            posix_root.mkdir()
            with (
                mock.patch("harness.cluster.supports_process_pause", return_value=True),
                mock.patch.object(signal, "SIGSTOP", fake_stop, create=True),
                mock.patch.object(signal, "SIGCONT", fake_cont, create=True),
            ):
                child1 = _SignalChild(pid=101)
                child2 = _SignalChild(pid=102)
                with ExitStack() as stack:
                    cluster = Cluster(Path(sys.executable), posix_root, stack, nodes=("n1", "n2"))
                    cluster.children["n1"] = child1
                    cluster.children["n2"] = child2

                    cluster.pause_process("n1")
                    # Idempotent duplicate pause sends SIGSTOP only once.
                    cluster.pause_process("n1")
                    self.assertEqual(cluster.paused_nodes, {"n1"})
                    self.assertEqual(child1.events, [("signal", fake_stop)])

                    cluster.resume_process("n1")
                    self.assertEqual(cluster.paused_nodes, set())
                    self.assertEqual(
                        child1.events,
                        [("signal", fake_stop), ("signal", fake_cont)],
                    )

                    # Pause both n1 (stopped manually) and n2 (left paused for ExitStack teardown).
                    cluster.pause_process("n1")
                    cluster.pause_process("n2")
                    cluster.stop("n1")
                    self.assertNotIn("n1", cluster.paused_nodes)
                    self.assertEqual(
                        child1.events[-3:],
                        [("signal", fake_cont), ("kill",), ("wait",)],
                    )

                # ExitStack teardown must have sent SIGCONT to n2 strictly before kill() and wait().
                self.assertEqual(cluster.paused_nodes, set())
                self.assertEqual(
                    child2.events,
                    [("signal", fake_stop), ("signal", fake_cont), ("kill",), ("wait",)],
                )

                # 3. Exception mid-scenario still resumes paused child before kill().
                exc_root = root / "posix-exc"
                exc_root.mkdir()
                child3 = _SignalChild(pid=103)
                with self.assertRaises(RuntimeError):
                    with ExitStack() as stack:
                        exc_cluster = Cluster(
                            Path(sys.executable), exc_root, stack, nodes=("n1",)
                        )
                        exc_cluster.children["n1"] = child3
                        exc_cluster.pause_process("n1")
                        raise RuntimeError("boom while paused")
                self.assertEqual(exc_cluster.paused_nodes, set())
                self.assertEqual(
                    child3.events,
                    [("signal", fake_stop), ("signal", fake_cont), ("kill",), ("wait",)],
                )


class LinearizabilityCheckerTest(unittest.TestCase):
    def _assert_valid_witness(self, ops, result, *, initial_states=None):
        self.assertIsInstance(result, LinearizabilityResult)
        self.assertTrue(result.ok, result.violation)
        self.assertIsNone(result.violation)
        self.assertIsNotNone(result.witness_order)
        init_map = initial_states or {}
        by_id = {op.op_id: op for op in ops}
        by_key = {}
        for op in ops:
            by_key.setdefault(str(op.key), []).append(op)
        for key_str, key_ops in by_key.items():
            order = result.witness_order[key_str]
            req_ids = {op.op_id for op in key_ops if op.outcome == "ok"}
            self.assertTrue(req_ids.issubset(set(order)), (key_str, req_ids, order))
            self.assertEqual(len(order), len(set(order)), "duplicate op_id in witness")
            pos = {op_id: idx for idx, op_id in enumerate(order)}
            # Replay state transitions and verify all real-time edges.
            sample_key = key_ops[0].key
            state = init_map.get(sample_key, None)
            for op_id in order:
                op = by_id[op_id]
                self.assertNotEqual(op.outcome, "err")
                ok, state = _try_apply(op, state)
                self.assertTrue(ok, f"witness replay failed at op {op}")
            for i_id in order:
                for j_id in order:
                    if i_id != j_id and _precedes(by_id[i_id], by_id[j_id]):
                        self.assertLess(
                            pos[i_id],
                            pos[j_id],
                            f"real-time violation in witness: {i_id} must precede {j_id}",
                        )

    # --- Positive controls ---
    def test_positive_empty_and_sequential_multikey_history(self):
        empty = check_linearizability([])
        self.assertTrue(empty.ok)
        self.assertEqual(empty.checked_keys, 0)
        self.assertEqual(empty.ops_checked, 0)
        self.assertEqual(empty.witness_order, {})

        ops = [
            Op(1, "c1", "k1", "read", invoke_ns=1, complete_ns=5, outcome="ok", observed=None),
            Op(2, "c1", "k1", "write", value="v1", invoke_ns=10, complete_ns=15, outcome="ok"),
            Op(3, "c2", "k1", "read", invoke_ns=20, complete_ns=25, outcome="ok", observed="v1"),
            Op(4, "c2", "k1", "delete", invoke_ns=30, complete_ns=35, outcome="ok"),
            Op(5, "c1", "k1", "read", invoke_ns=40, complete_ns=45, outcome="ok", observed=None),
            Op(6, "c1", "k2", "write", value="x", invoke_ns=2, complete_ns=6, outcome="ok"),
            Op(7, "c2", "k2", "read", invoke_ns=7, complete_ns=12, outcome="ok", observed="x"),
        ]
        res = check_linearizability(ops)
        self.assertEqual(res.checked_keys, 2)
        self.assertEqual(res.ops_checked, 7)
        self._assert_valid_witness(ops, res)

    def test_positive_concurrent_overlapping_rw_history(self):
        ops = [
            Op(1, "c1", "k0", "write", value="A", invoke_ns=0, complete_ns=50, outcome="ok"),
            Op(2, "c2", "k0", "write", value="B", invoke_ns=10, complete_ns=60, outcome="ok"),
            Op(3, "c3", "k0", "read", invoke_ns=5, complete_ns=25, outcome="ok", observed="B"),
            Op(4, "c4", "k0", "read", invoke_ns=30, complete_ns=70, outcome="ok", observed="A"),
            Op(5, "c1", "k0", "read", invoke_ns=80, complete_ns=90, outcome="ok", observed="A"),
        ]
        res = check_linearizability(ops)
        self._assert_valid_witness(ops, res)

    def test_positive_uncertain_write_that_took_effect_including_late_commit(self):
        # Case A: uncertain write observed by concurrent/subsequent read.
        ops = [
            Op(1, "c1", "k0", "write", value="init", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c1", "k0", "write", value="maybe", invoke_ns=15, complete_ns=20, outcome="uncertain"),
            # Read after client timeout still sees "init", then later read sees "maybe"
            # (valid under Jepsen [invoke_ns, +inf) uncertain semantics!).
            Op(3, "c2", "k0", "read", invoke_ns=25, complete_ns=30, outcome="ok", observed="init"),
            Op(4, "c2", "k0", "read", invoke_ns=35, complete_ns=40, outcome="ok", observed="maybe"),
            Op(5, "c3", "k0", "write", value="final", invoke_ns=45, complete_ns=50, outcome="ok"),
            Op(6, "c3", "k0", "read", invoke_ns=55, complete_ns=60, outcome="ok", observed="final"),
        ]
        res = check_linearizability(ops)
        self._assert_valid_witness(ops, res)
        self.assertIn(2, res.witness_order["k0"])

    def test_positive_uncertain_write_that_did_not_take_effect(self):
        ops = [
            Op(1, "c1", "k0", "write", value="v1", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c2", "k0", "write", value="lost-timeout", invoke_ns=15, complete_ns=25, outcome="uncertain"),
            Op(3, "c3", "k0", "write", value="never-completed", invoke_ns=18, complete_ns=None, outcome="uncertain"),
            Op(4, "c1", "k0", "read", invoke_ns=30, complete_ns=40, outcome="ok", observed="v1"),
            Op(5, "c2", "k0", "read", invoke_ns=45, complete_ns=55, outcome="ok", observed="v1"),
        ]
        res = check_linearizability(ops)
        self._assert_valid_witness(ops, res)
        self.assertNotIn(2, res.witness_order["k0"])
        self.assertNotIn(3, res.witness_order["k0"])

    def test_positive_cas_valid_linearization(self):
        ops = [
            Op(1, "c1", "k0", "cas", expected=None, value="v1", invoke_ns=0, complete_ns=20, outcome="ok", observed=True),
            # Concurrent CAS racing from None -> "v1b" loses cleanly (observed=False).
            Op(2, "c2", "k0", "cas", expected=None, value="v1b", invoke_ns=5, complete_ns=25, outcome="ok", observed=False),
            # Uncertain CAS v1 -> v2 actually succeeded and is observed by op 4.
            Op(3, "c1", "k0", "cas", expected="v1", value="v2", invoke_ns=30, complete_ns=40, outcome="uncertain"),
            Op(4, "c2", "k0", "cas", expected="v2", value="v3", invoke_ns=45, complete_ns=55, outcome="ok", observed="v3"),
            Op(5, "c3", "k0", "read", invoke_ns=60, complete_ns=70, outcome="ok", observed="v3"),
        ]
        res = check_linearizability(ops)
        self._assert_valid_witness(ops, res)

    def test_positive_history_recorder_concurrent_threads_and_json_roundtrip(self):
        recorder = HistoryRecorder()
        store = {}
        store_lock = threading.Lock()
        keys_pool = ("k0", "k1", "k2", "k3")
        errors = []

        def worker(tid):
            rng = random.Random(100 + tid)
            try:
                for step in range(25):
                    key = rng.choice(keys_pool)
                    roll = rng.random()
                    if roll < 0.45:
                        val = f"t{tid}-s{step}"
                        h = recorder.invoke(f"c{tid}", key, "write", value=val, node="node-1")
                        # Simulate occasional uncertain write (half actually apply, half drop).
                        if step % 9 == 0:
                            if step % 18 == 0:
                                with store_lock:
                                    store[key] = val
                            recorder.complete(h, "uncertain", error="simulated timeout")
                        else:
                            with store_lock:
                                store[key] = val
                            recorder.complete(h, "ok", observed=val)
                    else:
                        h = recorder.invoke(f"c{tid}", key, "read", node="node-2")
                        with store_lock:
                            obs = store.get(key)
                        recorder.complete(h, "ok", observed=obs)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertEqual(errors, [])

        recorded = recorder.ops()
        self.assertEqual(len(recorded), 150)
        # Verify monotonic timestamps per op.
        for op in recorded:
            self.assertIsNotNone(op.complete_ns)
            self.assertLess(op.invoke_ns, op.complete_ns)

        # Verify JSON round-trip for EvidenceBundle persistence.
        serialized = recorder.to_dict()
        roundtripped = HistoryRecorder.from_dict(json.loads(json.dumps(serialized)))
        self.assertEqual(roundtripped, recorded)

        res = check_linearizability(recorder)
        self._assert_valid_witness(recorded, res)

    # --- Negative controls (MUST detect violation!) ---
    def test_negative_stale_read_after_completed_write(self):
        # Strictly separated intervals AND exact boundary [1, 10] -> [10, 20].
        for read_invoke in (11, 10):
            with self.subTest(read_invoke=read_invoke):
                ops = [
                    Op(1, "c1", "k0", "write", value="v1", invoke_ns=1, complete_ns=10, outcome="ok"),
                    Op(2, "c2", "k0", "read", invoke_ns=read_invoke, complete_ns=20, outcome="ok", observed=None),
                ]
                res = check_linearizability(ops)
                self.assertFalse(res.ok)
                self.assertIsNotNone(res.violation)
                self.assertIsNone(res.witness_order)

    def test_negative_lost_acknowledged_write(self):
        ops = [
            Op(1, "c1", "k0", "write", value="v1", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c1", "k0", "write", value="v2", invoke_ns=15, complete_ns=25, outcome="ok"),
            Op(3, "c2", "k0", "read", invoke_ns=30, complete_ns=40, outcome="ok", observed="v1"),
        ]
        res = check_linearizability(ops)
        self.assertFalse(res.ok)
        self.assertIn("k0", res.violation)
        self.assertIsNone(res.witness_order)

    def test_negative_split_brain_divergent_reads_and_impossible_cycle(self):
        # Case 1: Concurrent reads r1=A and r2=B after both w(A) and w(B) completed.
        ops_post_write = [
            Op(1, "c1", "k0", "write", value="A", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c2", "k0", "write", value="B", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(3, "c3", "k0", "read", invoke_ns=20, complete_ns=30, outcome="ok", observed="A"),
            Op(4, "c4", "k0", "read", invoke_ns=20, complete_ns=30, outcome="ok", observed="B"),
        ]
        res1 = check_linearizability(ops_post_write)
        self.assertFalse(res1.ok)
        self.assertIsNone(res1.witness_order)

        # Case 2: Impossible cycle r1=A -> r2=B -> r3=A during overlapping w(A), w(B).
        ops_cycle = [
            Op(1, "c1", "k0", "write", value="A", invoke_ns=0, complete_ns=100, outcome="ok"),
            Op(2, "c2", "k0", "write", value="B", invoke_ns=0, complete_ns=100, outcome="ok"),
            Op(3, "c3", "k0", "read", invoke_ns=10, complete_ns=20, outcome="ok", observed="A"),
            Op(4, "c3", "k0", "read", invoke_ns=30, complete_ns=40, outcome="ok", observed="B"),
            Op(5, "c3", "k0", "read", invoke_ns=50, complete_ns=60, outcome="ok", observed="A"),
        ]
        res2 = check_linearizability(ops_cycle)
        self.assertFalse(res2.ok)
        self.assertIsNone(res2.witness_order)

    def test_negative_dirty_read_of_failed_err_write(self):
        ops = [
            Op(1, "c1", "k0", "write", value="v1", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c2", "k0", "write", value="dirty-err", invoke_ns=15, complete_ns=25, outcome="err"),
            Op(3, "c3", "k0", "read", invoke_ns=30, complete_ns=40, outcome="ok", observed="dirty-err"),
        ]
        res = check_linearizability(ops)
        self.assertFalse(res.ok)
        self.assertIsNone(res.witness_order)

    def test_negative_future_uncertain_write_and_double_apply_and_invalid_cas(self):
        # Reading value of uncertain write before it was even invoked must fail.
        ops_future = [
            Op(1, "c1", "k0", "read", invoke_ns=0, complete_ns=10, outcome="ok", observed="future"),
            Op(2, "c2", "k0", "write", value="future", invoke_ns=20, complete_ns=30, outcome="uncertain"),
        ]
        self.assertFalse(check_linearizability(ops_future).ok)

        # Uncertain write cannot take effect twice.
        ops_double = [
            Op(1, "c1", "k0", "write", value="A", invoke_ns=0, complete_ns=10, outcome="uncertain"),
            Op(2, "c2", "k0", "read", invoke_ns=5, complete_ns=12, outcome="ok", observed="A"),
            Op(3, "c3", "k0", "write", value="B", invoke_ns=15, complete_ns=20, outcome="ok"),
            Op(4, "c2", "k0", "read", invoke_ns=25, complete_ns=30, outcome="ok", observed="B"),
            Op(5, "c2", "k0", "read", invoke_ns=35, complete_ns=40, outcome="ok", observed="A"),
        ]
        self.assertFalse(check_linearizability(ops_double).ok)

        # CAS claiming ok when expected does not match current state must fail.
        ops_bad_cas = [
            Op(1, "c1", "k0", "write", value="v1", invoke_ns=0, complete_ns=10, outcome="ok"),
            Op(2, "c2", "k0", "cas", expected="wrong", value="v2", invoke_ns=15, complete_ns=25, outcome="ok", observed=True),
        ]
        self.assertFalse(check_linearizability(ops_bad_cas).ok)

        # Budget exhaustion fails explicitly instead of silently passing.
        ops_budget = [
            Op(1, "c1", "k0", "write", value="A", invoke_ns=0, complete_ns=50, outcome="ok"),
            Op(2, "c2", "k0", "write", value="B", invoke_ns=0, complete_ns=50, outcome="ok"),
            Op(3, "c3", "k0", "read", invoke_ns=60, complete_ns=70, outcome="ok", observed="B"),
        ]
        budget_res = check_linearizability(ops_budget, max_steps_per_key=1)
        self.assertFalse(budget_res.ok)
        self.assertIn("budget exhausted", budget_res.violation)


class Step04MtlsAndRollingUpgradeTest(unittest.TestCase):
    def test_discovers_step04_scenarios_without_changing_ci_default(self):
        scenarios = discover_scenarios()
        names = [s.name for s in scenarios]
        self.assertIn("step04.mtls_rotation", names)
        self.assertIn("step04.rolling_upgrade", names)

        step04 = select_scenarios(scenarios, suites=["step04"])
        self.assertEqual(
            [s.name for s in step04],
            ["step04.mtls_rotation", "step04.rolling_upgrade"],
        )
        for item in step04:
            self.assertEqual(item.suite, "step04")
            self.assertFalse(item.ci)

        # Default --ci suite MUST stay step01.* only.
        ci_only = select_scenarios(scenarios, ci_only=True)
        self.assertEqual(
            [s.name for s in ci_only],
            ["step01.old", "step01.blank", "step01.partition"],
        )

        proc = subprocess.run(
            [sys.executable, "-B", str(QUALIFY_PY), "--list", "--json", "--suite", "step04"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        parsed = json.loads(proc.stdout)
        self.assertEqual(
            [item["name"] for item in parsed],
            ["step04.mtls_rotation", "step04.rolling_upgrade"],
        )
        self.assertTrue(all(item["ci"] is False for item in parsed))

    def test_qualify_old_binary_cli_flag_parsing_and_env_scoping(self):
        parser = qualify.build_parser()
        parsed_default = parser.parse_args(["--list"])
        self.assertIsNone(parsed_default.old_binary)

        parsed_opt = parser.parse_args(["--old-binary", "/opt/reddb-old/red", "--list"])
        self.assertEqual(parsed_opt.old_binary, Path("/opt/reddb-old/red"))

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            old_bin = root / "red-old"
            new_bin = root / "red-new"
            out_dir = root / "out"
            old_bin.write_text("old", encoding="utf-8")
            new_bin.write_text("new", encoding="utf-8")

            observed_env = []

            def _fake_run_scenarios(selected, binary, output, **kwargs):
                observed_env.append(
                    os.environ.get(step04_mtls_rotation_and_rolling_upgrade.OLD_BINARY_ENV)
                )
                return {
                    "binary": str(binary),
                    "output": str(output),
                    "passed": True,
                    "scenarios": [],
                }

            prior = os.environ.get(step04_mtls_rotation_and_rolling_upgrade.OLD_BINARY_ENV)
            with mock.patch.object(qualify, "run_scenarios", side_effect=_fake_run_scenarios):
                rc = qualify.main(
                    [
                        "--binary",
                        str(new_bin),
                        "--output",
                        str(out_dir),
                        "--old-binary",
                        str(old_bin),
                        "--scenario",
                        "step04.rolling_upgrade",
                        "--no-lock",
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(observed_env, [str(old_bin.resolve())])
            self.assertEqual(
                os.environ.get(step04_mtls_rotation_and_rolling_upgrade.OLD_BINARY_ENV),
                prior,
            )

    def test_step04_mtls_rotation_returns_explicit_skip_bundle_when_prereqs_missing(self):
        mod = step04_mtls_rotation_and_rolling_upgrade
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Missing SIGHUP -> structured skipped EvidenceBundle.
            sighup_dir = root / "no-sighup"
            sighup_dir.mkdir()
            with mock.patch.object(mod, "supports_sighup", return_value=False):
                bundle = mod.run_step04_mtls_rotation(
                    Path(sys.executable), sighup_dir, seed=11, commit="deadbeef"
                )
            self.assertTrue(bundle.passed)
            self.assertTrue(bundle.metrics.get("skipped"))
            self.assertIn("SIGHUP", bundle.metrics.get("skip_reason", ""))
            evidence = json.loads((sighup_dir / "evidence.json").read_text(encoding="utf-8"))
            self.assertTrue(evidence["metrics"]["skipped"])
            self.assertEqual(evidence["scenario"], "step04.mtls_rotation")

            # 2. Missing openssl CLI -> structured skipped EvidenceBundle.
            openssl_dir = root / "no-openssl"
            openssl_dir.mkdir()
            with (
                mock.patch.object(mod, "supports_sighup", return_value=True),
                mock.patch.object(mod, "find_openssl", return_value=None),
            ):
                bundle2 = mod.run_step04_mtls_rotation(
                    Path(sys.executable), openssl_dir, seed=12, commit="deadbeef"
                )
            self.assertTrue(bundle2.passed)
            self.assertTrue(bundle2.metrics.get("skipped"))
            self.assertIn("openssl", bundle2.metrics.get("skip_reason", ""))

            # 3. On Windows (or any platform without SIGHUP), CLI execution exits 0 with skipped summary.
            if not mod.supports_sighup():
                cli_out = root / "qualify-step04-skip"
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        str(QUALIFY_PY),
                        str(sys.executable),
                        str(cli_out),
                        "--scenario",
                        "step04.mtls_rotation",
                        "--no-lock",
                        "--json",
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                summary = json.loads((cli_out / "summary.json").read_text(encoding="utf-8"))
                self.assertEqual(len(summary["scenarios"]), 1)
                self.assertTrue(summary["scenarios"][0].get("skipped"))
                self.assertIn("SIGHUP", summary["scenarios"][0].get("skip_reason", ""))

    def test_step04_rolling_upgrade_helpers_resolve_binaries_and_plan_order(self):
        mod = step04_mtls_rotation_and_rolling_upgrade
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bin_new = root / "red-new"
            bin_env = root / "red-env-old"
            bin_arg = root / "red-arg-old"
            for p in (bin_new, bin_env, bin_arg):
                p.write_text("bin", encoding="utf-8")

            # Fallback to N->N self-upgrade when neither arg nor env is set.
            start, cross = mod.resolve_old_binary(bin_new, environ={})
            self.assertEqual(start, bin_new.resolve())
            self.assertFalse(cross)

            # Env REDDB_CHAOS_OLD_BINARY selects cross-version starting binary.
            start, cross = mod.resolve_old_binary(
                bin_new, environ={mod.OLD_BINARY_ENV: str(bin_env)}
            )
            self.assertEqual(start, bin_env.resolve())
            self.assertTrue(cross)

            # Explicit old_binary arg takes precedence over env.
            start, cross = mod.resolve_old_binary(
                bin_new,
                old_binary=bin_arg,
                environ={mod.OLD_BINARY_ENV: str(bin_env)},
            )
            self.assertEqual(start, bin_arg.resolve())
            self.assertTrue(cross)

            # Missing explicit old binary fails closed.
            with self.assertRaises(FileNotFoundError):
                mod.resolve_old_binary(bin_new, old_binary=root / "missing-red", environ={})

        # Rolling upgrade plan puts followers first and leader last.
        self.assertEqual(
            mod.plan_rolling_upgrade_order(("node-1", "node-2", "node-3"), "node-1"),
            ("node-2", "node-3", "node-1"),
        )
        self.assertEqual(
            mod.plan_rolling_upgrade_order(("node-1", "node-2", "node-3"), "node-2"),
            ("node-1", "node-3", "node-2"),
        )
        self.assertEqual(
            mod.plan_rolling_upgrade_order(("node-1", "node-2", "node-3"), "node-3"),
            ("node-1", "node-2", "node-3"),
        )
        self.assertEqual(
            mod.plan_rolling_upgrade_order(("node-1", "node-2", "node-3"), None),
            ("node-1", "node-2", "node-3"),
        )

    def test_step04_mtls_env_sighup_and_openssl_cert_rotation_handshake(self):
        mod = step04_mtls_rotation_and_rolling_upgrade
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Verify per-node mTLS env mapping.
            env = mod.build_mtls_node_env(
                "node-1",
                ca_cert=root / "ca.pem",
                node_cert=root / "node-1.pem",
                node_key=root / "node-1.key",
                grpc_tls_port=15051,
                http_tls_port=15080,
            )
            self.assertEqual(env["REDDB_GRPC_TLS_BIND"], "127.0.0.1:15051")
            self.assertEqual(env["REDDB_HTTP_TLS_BIND"], "127.0.0.1:15080")
            self.assertEqual(env["REDDB_GRPC_CLIENT_CA"], str(root / "ca.pem"))
            self.assertEqual(env["REDDB_GRPC_CLIENT_CERT"], str(root / "node-1.pem"))
            self.assertEqual(env["REDDB_GRPC_CLIENT_KEY"], str(root / "node-1.key"))
            self.assertEqual(env["REDDB_GRPC_TLS_CLIENT_CA"], str(root / "ca.pem"))
            self.assertEqual(env["REDDB_HTTP_TLS_CLIENT_CA"], str(root / "ca.pem"))

            # 2. Verify send_sighup dispatches signal.SIGHUP and journals the event.
            fake_hup = getattr(signal, "SIGHUP", 1)

            class _FakeChild:
                def __init__(self):
                    self.pid = 7777
                    self.signals = []

                def poll(self):
                    return None

                def send_signal(self, sig):
                    self.signals.append(sig)

                def kill(self):
                    pass

                def wait(self, timeout=None):
                    return 0

            c_root = root / "c"
            c_root.mkdir()
            with (
                mock.patch.object(mod, "supports_sighup", return_value=True),
                mock.patch.object(signal, "SIGHUP", fake_hup, create=True),
            ):
                with ExitStack() as stack:
                    cluster = Cluster(Path(sys.executable), c_root, stack, nodes=("node-1",))
                    fake = _FakeChild()
                    cluster.children["node-1"] = fake
                    mod.send_sighup(cluster, "node-1")
                    self.assertEqual(fake.signals, [fake_hup])
                    self.assertTrue(
                        any(
                            ev.get("stage") == "sighup_sent" and ev.get("node") == "node-1"
                            for ev in cluster.journal.fault_timeline
                        )
                    )
                    cluster.children.clear()

            # 3. Real OpenSSL CA + leaf rotation + live loopback mTLS handshake verification.
            openssl_bin = mod.find_openssl()
            if openssl_bin:
                pki_dir = root / "pki"
                ca_cert, ca_key = mod.generate_ephemeral_ca(pki_dir, openssl_bin=openssl_bin)
                self.assertTrue(ca_cert.is_file() and ca_key.is_file())

                client_cert, client_key, _ = mod.issue_leaf_cert(
                    pki_dir, ca_cert, ca_key, "client-1", generation=1, openssl_bin=openssl_bin
                )
                node_cert, node_key, fp1 = mod.issue_leaf_cert(
                    pki_dir, ca_cert, ca_key, "node-1", generation=1, openssl_bin=openssl_bin
                )
                self.assertEqual(len(fp1), 64)

                # Rotate node-1 cert atomically on disk to generation 2.
                node_cert2, node_key2, fp2 = mod.issue_leaf_cert(
                    pki_dir, ca_cert, ca_key, "node-1", generation=2, openssl_bin=openssl_bin
                )
                self.assertEqual(node_cert2, node_cert)
                self.assertEqual(node_key2, node_key)
                self.assertNotEqual(fp1, fp2)
                self.assertEqual(mod.cert_pem_sha256(node_cert2), fp2)

                # Verify zero leftover temporary CSR/CNF/tmp files after atomic install.
                leftovers = [p.name for p in pki_dir.iterdir() if p.name.startswith(".")]
                self.assertEqual(leftovers, [])

                # Spin up a real stdlib mTLS server with the rotated leaf cert and probe it.
                server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                server_ctx.load_cert_chain(certfile=str(node_cert2), keyfile=str(node_key2))
                server_ctx.load_verify_locations(cafile=str(ca_cert))
                server_ctx.verify_mode = ssl.CERT_REQUIRED
                server_ctx.num_tickets = 0

                srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                srv_sock.bind(("127.0.0.1", 0))
                srv_sock.listen(1)
                tls_port = srv_sock.getsockname()[1]

                server_err = []

                def _accept_once():
                    try:
                        conn, _ = srv_sock.accept()
                        with conn:
                            with server_ctx.wrap_socket(conn, server_side=True) as tls_conn:
                                tls_conn.recv(16)
                    except BaseException as exc:
                        server_err.append(exc)
                    finally:
                        srv_sock.close()

                t = threading.Thread(target=_accept_once, daemon=True)
                t.start()
                observed_fp = mod.probe_mtls_tls_endpoint(
                    "127.0.0.1",
                    tls_port,
                    ca_cert=ca_cert,
                    client_cert=client_cert,
                    client_key=client_key,
                )
                t.join(timeout=5.0)
                self.assertEqual(server_err, [])
                self.assertEqual(observed_fp, fp2)


if __name__ == "__main__":
    unittest.main()
