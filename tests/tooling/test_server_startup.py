from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/bench/server-startup.py"
spec = importlib.util.spec_from_file_location("server_startup", SCRIPT)
startup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(startup)


def graph(version, status):
    return {
        "nodes": [{"id": "primary", "kind": "primary", "healthy": True}],
        "metadata": {"node_count": 1, "graph_version": version, "cache_status": status},
    }


class ServerStartupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.args = SimpleNamespace(startup_policy=None, reopen=False, idle_seconds=1,
                                    queries=0, topology_graph=False)

    def benchmark_rows(self, *options):
        with patch.object(startup, "psutil", object(), create=True), \
                redirect_stdout(io.StringIO()) as output:
            startup.main(["--binary", str(SCRIPT), *options])
        return [json.loads(line) for line in output.getvalue().splitlines()]

    @patch.object(startup.http.client, "HTTPConnection")
    def test_only_authenticated_get_sends_bearer_token(self, connection):
        client = connection.return_value
        response = client.getresponse.return_value
        response.status = 200
        response.read.return_value = b"{}"
        startup.request(32100, "/health/ready")
        startup.request(32100, "/v1/topology/graph", token="session")
        ready, topology = client.request.call_args_list
        self.assertNotIn("Authorization", ready.kwargs.get("headers", {}))
        self.assertEqual(topology.args, ("GET", "/v1/topology/graph"))
        self.assertEqual(topology.kwargs["headers"]["Authorization"], "Bearer session")
        self.assertEqual(client.close.call_count, 2)

    @patch.object(startup, "measure")
    def test_single_binary_keeps_original_run_count_and_output(self, measure):
        measure.return_value = {"scenario": "fresh"}
        rows = self.benchmark_rows()
        self.assertEqual(measure.call_count, 3)
        self.assertEqual(rows, [{"run": run, "scenario": "fresh"} for run in range(1, 4)])

    @patch.object(startup, "measure", return_value={})
    def test_explicit_warmup_is_per_binary_and_never_reported(self, measure):
        for count in (0, 2):
            with self.subTest(count=count):
                measure.reset_mock()
                rows = self.benchmark_rows("--label", "a", "--compare-binary", str(SCRIPT),
                                           "--compare-label", "b", "--warmup", str(count),
                                           "--runs", "1")
                self.assertEqual(measure.call_count, 2 * (count + 1))
                self.assertEqual(rows, [{"run": 1, "position": 1, "label": "a"},
                                        {"run": 1, "position": 2, "label": "b"}])

    def test_pairs_alternate_discard_warmup_and_isolate_every_reopen(self):
        a, b = SCRIPT, Path(__file__).resolve()
        launches = []

        def fake_measure(args, binary, folder, password, reopen):
            self.assertEqual((folder / "password").read_text(), password)
            launches.append((binary, folder, password, reopen))
            if reopen:
                return {"ready_ms": len(launches)}

        passwords = [f"secret{i}" for i in range(8)]
        with patch.object(startup, "measure", side_effect=fake_measure), \
                patch.object(startup.secrets, "token_urlsafe", side_effect=passwords):
            rows = self.benchmark_rows("--label", "old", "--compare-binary", str(b),
                                       "--compare-label", "new", "--runs", "3", "--reopen")
        self.assertEqual([binary for binary, *_ in launches[::2]], [b, a, a, b, b, a, a, b])
        self.assertEqual([password for _, _, password, _ in launches[::2]], passwords)
        self.assertEqual(len({folder for _, folder, *_ in launches}), 8)
        for bootstrap, timed in zip(launches[::2], launches[1::2]):
            self.assertEqual(bootstrap, (*timed[:3], False))
            self.assertTrue(timed[3])
            self.assertFalse(timed[1].exists())
        self.assertNotIn("secret", json.dumps(rows))
        self.assertEqual([(r["run"], r["position"], r["label"], r["ready_ms"]) for r in rows],
                         [(1, 1, "old", 6), (1, 2, "new", 8), (2, 1, "new", 10),
                          (2, 2, "old", 12), (3, 1, "old", 14), (3, 2, "new", 16)])

    @patch.object(startup, "measure")
    def test_invalid_comparison_fails_before_launch(self, measure):
        pair = ["--compare-binary", str(SCRIPT)]
        for options in (["--warmup", "-1"], ["--compare-label", "new"], pair,
                        [*pair, "--label", "same", "--compare-label", "same"],
                        [*pair, "--label", "  ", "--compare-label", "new"]):
            with self.subTest(options=options), redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit):
                self.benchmark_rows(*options)
        measure.assert_not_called()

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
        with patch.object(startup.time, "perf_counter", side_effect=[1, 1.05, 1.2, 1.25]):
            result = startup.measure(self.args, "red", self.folder, "temporary", False)
        command = launch.call_args.args[0]
        self.assertNotIn("--startup-policy", command)
        self.assertNotIn("temporary", command)
        self.assertIn("127.0.0.1:0", command)
        self.assertNotIn("REDDB_NO_AUTH", launch.call_args.kwargs["env"])
        request.assert_called_with(32100, "/query", {"query": "SELECT 42 AS answer"}, "session")
        self.assertEqual((result["ready_ms"], result["authenticated_select_ms"]), (50, 250))
        self.assertEqual((result["login_ms"], result["first_query_ms"]), (150, 50))
        self.assertFalse(any(key.startswith("topology_") for key in result))
        launch.return_value.terminate.assert_called_once()
        launch.return_value.wait.assert_called_once()

    @patch.object(startup, "wait_for_listener", return_value=32100)
    @patch.object(subprocess, "Popen")
    def test_topology_follows_idle_and_queries_and_records_both_cold_responses(self, launch, listener):
        self.args.topology_graph = True
        self.args.queries = 1
        select = {"ok": True, "result": {"records": [{"values": {"answer": 42}}]}}
        replies = [{}, {"token": "session"}, select, select, graph(1, "cold"), graph(2, "cold")]
        with patch.object(startup, "request", side_effect=replies) as request:
            def idle(server, seconds):
                self.assertEqual(request.call_count, 3)
                return {"threads": 3}

            times = [0, 1, 2, 3, 4, 5, 6, 6.05, 7, 7.01]
            with patch.object(startup, "idle_resources", side_effect=idle), \
                    patch.object(startup.time, "perf_counter", side_effect=times):
                result = startup.measure(self.args, "red", self.folder, "temporary", False)
        self.assertEqual(request.call_args_list[3:], [
            call(32100, "/query", {"query": "SELECT 42 AS answer"}, "session"),
            call(32100, "/v1/topology/graph", token="session"),
            call(32100, "/v1/topology/graph", token="session"),
        ])
        self.assertEqual((result["threads"], result["sequential_queries"]), (3, 1))
        self.assertEqual((result["topology_first_ms"], result["topology_repeat_ms"]), (50, 10))
        for phase, version in [("first", 1), ("repeat", 2)]:
            self.assertEqual(result[f"topology_{phase}_graph_version"], version)
            self.assertEqual(result[f"topology_{phase}_cache_status"], "cold")
            self.assertEqual(result[f"topology_{phase}_node_count"], 1)
        self.assertNotIn("session", json.dumps(result))

    def test_topology_rejects_invalid_documents_without_echoing_them(self):
        valid = graph(1, "hit")
        for invalid in (None, {}, {"nodes": []}, {**valid, "nodes": [{}]},
                        {**valid, "nodes": [{"id": "a", "kind": "replica", "healthy": True}]},
                        {**valid, "metadata": {**valid["metadata"], "node_count": 2}},
                        graph(0, "cold"), graph(True, "hit"), graph("1", "cold"),
                        graph(2, "secret")):
            with self.subTest(invalid=invalid), patch.object(startup, "request", side_effect=[valid, invalid]):
                with self.assertRaisesRegex(RuntimeError, "topology") as failure:
                    startup.topology_sample(32100, "session")
                self.assertNotIn("secret", str(failure.exception))
                self.assertNotIn("session", str(failure.exception))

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
        self.assertIsNone(startup.measure(self.args, "red", self.folder, "temporary", False))
        request.assert_called_with(32100, "/admin/shutdown", {}, "first")
        self.assertIn("--bootstrap-admin", launch.call_args.args[0])
        result = startup.measure(self.args, "red", self.folder, "temporary", True)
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
            startup.measure(self.args, "red", self.folder, "temporary", False)
        self.assertIn("--startup-policy", launch.call_args.args[0])
        launch.return_value.terminate.assert_called_once()
        launch.return_value.wait.assert_called_once()

    @patch.object(subprocess, "Popen")
    def test_timeout_escalates_to_kill_and_wait(self, launch):
        launch.return_value.wait.side_effect = [subprocess.TimeoutExpired("red", 30), 1]
        with patch.object(startup.time, "monotonic", side_effect=[0, 61]):
            with self.assertRaises(subprocess.TimeoutExpired):
                startup.measure(self.args, "red", self.folder, "temporary", False)
        launch.return_value.kill.assert_called_once()
        self.assertEqual(launch.return_value.wait.call_count, 2)
