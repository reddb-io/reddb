import importlib.util
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/bench/server-startup.py"
spec = importlib.util.spec_from_file_location("server_startup", SCRIPT)
startup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(startup)


class ServerStartupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.args = SimpleNamespace(binary="red", startup_policy=None, reopen=False, idle_seconds=1,
                                    queries=0)

    @patch.object(startup, "authenticated_query")
    def test_query_sample_excludes_startup_and_reports_nearest_rank(self, query):
        with patch.object(startup.time, "perf_counter", side_effect=[*range(100), 110]):
            result = startup.query_sample(32100, "session", 100)
        self.assertEqual(query.call_count, 100)
        self.assertEqual(result["query_p99_ms"], 1000)
        self.assertEqual(result["queries_per_second"], 0.909)

    def test_linux_memory_distinguishes_missing_private_bytes_from_zero(self):
        (self.folder / "status").write_text("Threads: 8\nVmHWM: 321 kB\nVmRSS: 210 kB\n")
        self.assertIsNone(startup.linux_memory(self.folder)["idle_private_kib"])
        (self.folder / "smaps_rollup").write_text(
            "Private_Clean: 10 kB\nPrivate_Dirty: 5 kB\nShared_Clean: 4 kB\n")
        self.assertEqual(startup.linux_memory(self.folder), {
            "peak_rss_kib": 321, "idle_rss_kib": 210, "idle_private_kib": 15, "threads": 8,
        })

    @patch.object(startup, "idle_resources", return_value={})
    @patch.object(startup, "request")
    @patch.object(startup, "wait_for_listener", return_value=32100)
    @patch.object(subprocess, "Popen")
    def test_default_binary_and_authenticated_query(self, launch, listener, request, sample):
        request.side_effect = [{}, {"token": "session"},
                               {"ok": True, "result": {"records": [{"values": {"answer": 42}}]}}]
        with patch.object(startup.time, "perf_counter", side_effect=[1, 1.05, 1.25]):
            result = startup.measure(self.args, self.folder, "temporary", False)
        command = launch.call_args.args[0]
        self.assertNotIn("--startup-policy", command)
        self.assertNotIn("temporary", command)
        self.assertIn("127.0.0.1:0", command)
        self.assertNotIn("REDDB_NO_AUTH", launch.call_args.kwargs["env"])
        request.assert_called_with(32100, "/query", {"query": "SELECT 42 AS answer"}, "session")
        self.assertEqual((result["ready_ms"], result["authenticated_select_ms"]), (50, 250))
        launch.return_value.terminate.assert_called_once()
        launch.return_value.wait.assert_called_once()

    @patch.object(startup, "idle_resources", return_value={})
    @patch.object(startup, "request")
    @patch.object(startup, "wait_for_listener", return_value=32100)
    @patch.object(subprocess, "Popen")
    def test_reopen_bootstraps_once_and_measures_the_second_process(self, launch, listener, request, sample):
        self.args.reopen = True
        request.side_effect = [
            {}, {"token": "first"}, {"ok": True},
            {}, {"token": "second"}, {"ok": True, "result": {"records": [{"values": {"answer": 42}}]}},
        ]
        self.assertIsNone(startup.measure(self.args, self.folder, "temporary", False))
        request.assert_called_with(32100, "/admin/shutdown", {}, "first")
        self.assertIn("--bootstrap-admin", launch.call_args.args[0])
        result = startup.measure(self.args, self.folder, "temporary", True)
        self.assertEqual(result["scenario"], "reopen")
        self.assertIn("--no-create-if-missing", launch.call_args.args[0])
        self.assertNotIn("--bootstrap-admin", launch.call_args.args[0])
        self.assertEqual(launch.call_args.kwargs["env"]["REDDB_CERTIFICATE_FILE"],
                         str(self.folder / "certificate"))
        request.assert_called_with(32100, "/query", {"query": "SELECT 42 AS answer"}, "second")
        sample.assert_called_once()

    @patch.object(startup, "request", side_effect=[{}, {"token": "session"}, {"ok": False}])
    @patch.object(startup, "wait_for_listener", return_value=32100)
    @patch.object(subprocess, "Popen")
    def test_invalid_query_fails_and_reaps_the_child(self, launch, listener, request):
        self.args.startup_policy = "adaptive"
        with self.assertRaisesRegex(RuntimeError, "authenticated SELECT"):
            startup.measure(self.args, self.folder, "temporary", False)
        self.assertIn("--startup-policy", launch.call_args.args[0])
        launch.return_value.terminate.assert_called_once()
        launch.return_value.wait.assert_called_once()

    @patch.object(subprocess, "Popen")
    def test_timeout_escalates_to_kill_and_wait(self, launch):
        launch.return_value.wait.side_effect = [subprocess.TimeoutExpired("red", 30), 1]
        with patch.object(startup.time, "monotonic", side_effect=[0, 61]):
            with self.assertRaises(subprocess.TimeoutExpired):
                startup.measure(self.args, self.folder, "temporary", False)
        launch.return_value.kill.assert_called_once()
        self.assertEqual(launch.return_value.wait.call_count, 2)
