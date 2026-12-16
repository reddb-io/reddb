"""Offline contracts only. No Kubernetes, releases, clock or throughput dependency."""
import copy
from contextlib import nullcontext, redirect_stdout
import csv
import io
import itertools
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import measure
import report
import rql
import run
import server_libc


def fixture(smoke=False):
    rows = []
    for tier, rate, block in itertools.product(("l1", "l2"), (0, 1536), range(1 if smoke else 18)):
        for slot, arm in enumerate(measure.ORDERS[block % 6]):
            rows.append(
                dict(
                    tier=tier,
                    rate=rate,
                    block=block,
                    arm=arm,
                    slot=slot,
                    verified=256 if smoke else (4096 if rate else 8192),
                    p50=1,
                    p95=2,
                    p99={"A": 10, "B": 12, "C": 9}[arm],
                    p999=13,
                    planned99=14,
                    delay99=1,
                    ops_s=100,
                    cpu_us=50,
                    anonymous_kib=200,
                    rss_kib=300,
                    throttled_us=0,
                    evictions=0,
                )
            )
    return rows


class ServerLibc(unittest.TestCase):
    def test_mixed_clients_cover_every_post_restart_key_once(self):
        inserts, reads = [], []
        with patch.object(server_libc, "connect"), \
                patch.object(server_libc, "insert", lambda _, key: inserts.append(key)), \
                patch.object(server_libc, "lookup", lambda _, key: reads.append(key)):
            for case, clients, count in server_libc.CASES:
                before = len(inserts)
                reads.clear()
                for n in range(clients):
                    server_libc.worker(case, n, clients, count)
                writes = len(inserts) - before
                self.assertEqual(writes, {"insert": 1000, "mixed4": 400}.get(case, 0))
                self.assertEqual(len(reads) - 50 * clients, count - writes)
                self.assertTrue(all(0 <= key < 1200 for key in reads))
        self.assertEqual(sorted(inserts), list(range(200, 1600)))

    def test_reject_wrong_value_even_on_successful_query(self):
        with patch.object(server_libc, "query", return_value={"records": [{"values": {"value": "v9"}}]}):
            with self.assertRaises(RuntimeError):
                server_libc.lookup(None, 8)


class Series(unittest.TestCase):
    def test_http_counters_ignore_other_transports_and_check_cache_tier(self):
        metrics = """
reddb_execution_active_limit 2
reddb_cache_blob_l1_entries{namespace="__all__"} 0
reddb_cache_blob_l2_bytes_in_use{namespace="__all__"} 42
reddb_cache_blob_evict_total{namespace="__all__",reason="capacity"} 17
http_execution_queue_wait_seconds_count{transport="https"} 1000
http_execution_queue_wait_seconds_sum{transport="https"} 444
http_execution_queue_wait_seconds_count{transport="http"} 20
http_execution_queue_wait_seconds_sum{transport="http"} 0.000005
http_handler_duration_seconds_count{transport="http"} 24
http_handler_duration_seconds_sum{transport="http"} 0.008
"""
        with patch("measure.request", return_value=metrics):
            got = measure.counters(Mock(), "l2")
            self.assertEqual(
                got, dict(evictions=17, wait_count=20, wait_us=5, handler_count=24, handler_us=8000)
            )
            with self.assertRaisesRegex(ValueError, "occupancy"):
                measure.counters(Mock(), "l1")

    def test_histogram_windows_use_separate_counts(self):
        start = dict(wait_count=200, wait_us=800, handler_count=220, handler_us=3000, evictions=3)
        end = dict(wait_count=202, wait_us=804, handler_count=223, handler_us=3300, evictions=4)
        self.assertEqual(
            measure.interval(start, end), dict(evictions=1, admission_us=2.0, handler_us=100.0)
        )
        for bad in (start, {**end, "wait_us": 0}, {**end, "handler_count": 220}):
            with self.assertRaises(ValueError):
                measure.interval(start, bad)

    def test_reject_partial_http_accounting(self):
        rows = fixture(True)
        config = dict(smoke=True, control="A")
        rows[0].update(handler_us=45)
        with self.assertRaises(ValueError):
            report.summarize(config, rows)
        rows[0].update(admission_us=3)
        with self.assertRaises(ValueError):
            report.summarize(config, rows)
        for row in rows:
            row.update(handler_us=45, admission_us=3)
        stats = report.summarize(config, rows)
        self.assertEqual(stats["l1-0"]["admission_us"]["B"], 3)

    def test_history_orders_runs_and_skips_smoke(self):
        with tempfile.TemporaryDirectory() as root:
            for day, smoke in ((3, False), (1, False), (2, True)):
                folder = Path(root) / f"run-{4-day}"
                folder.mkdir()
                config = dict(
                    smoke=smoke,
                    control="A",
                    started=f"2026-10-0{day}",
                    node="test",
                    arch="amd64",
                    runtime={"driver": "rust"},
                    artifacts={arm: dict(name=arm, sha256=arm * 64) for arm in "AB"},
                )
                (folder / "run.json").write_text(json.dumps(config))
                (folder / "samples.jsonl").write_text("\n".join(map(json.dumps, fixture(smoke))))
                with patch("sys.stdout", io.StringIO()):
                    report.write_report(folder)
                self.assertEqual(
                    "Paired p99" in (folder / "report.md").read_text(encoding="utf-8"), not smoke
                )
            output = io.StringIO()
            report.history(Path(root), output)
            rows = list(csv.DictReader(io.StringIO(output.getvalue())))
            self.assertEqual(
                [row["started"] for row in rows], ["2026-10-01"] * 4 + ["2026-10-03"] * 4
            )
            self.assertEqual(rows[0]["candidate_anonymous_kib"], "200.0")
            self.assertEqual(rows[0]["base_admission_us"], "")
            self.assertEqual(rows[0]["candidate_p50_ms"], "1.0")

    def test_paired_deltas_control_and_throttling(self):
        rows = fixture()
        rows[1]["throttled_us"] = 20
        rows[2]["throttled_us"] = 20
        for control, noise in (("A", 10), ("B", 25)):
            stats = report.summarize(dict(smoke=False, control=control), reversed(rows))
            self.assertEqual(len(stats), 4)
            self.assertEqual(stats["l1-0"]["throttled_blocks"], 1)
            values = stats["l1-0"]["p99"]
            self.assertAlmostEqual(values["paired_pct"], 20)
            self.assertAlmostEqual(values["control_abs_pct"], noise)
            self.assertEqual(values["lower"], 0)

    def test_smoke_has_no_paired_performance_claim(self):
        stats = report.summarize(dict(smoke=True, control="A"), fixture(True))
        self.assertNotIn("paired_pct", stats["l1-0"]["p99"])

    def test_reject_missing_duplicate_and_unbalanced(self):
        rows = fixture()
        config = dict(smoke=False, control="A")
        for invalid in (rows[:-1], rows + [rows[0]]):
            with self.assertRaises(ValueError):
                report.summarize(config, invalid)
        rows[1]["slot"], rows[2]["slot"] = 2, 1
        with self.assertRaisesRegex(ValueError, "Unbalanced"):
            report.summarize(config, rows)

    def test_reject_corrupt_measurements(self):
        for field, bad in (
            ("p50", 3),
            ("ops_s", float("nan")),
            ("verified", 1),
            ("p999", 5),
            ("evictions", 1),
            ("throttled_us", -1),
            ("slot", 2),
            ("arm", "X"),
            ("tier", "l3"),
            ("rate", 1500),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                rows = fixture()
                rows[0][field] = bad
                report.summarize(dict(smoke=False, control="A"), rows)

    def test_deltas_are_paired_before_taking_medians(self):
        rows = fixture()
        for row in rows:
            row["ops_s"] = {"A": [1, 2, 10], "B": [8, 1, 20], "C": [1, 2, 10]}[row["arm"]][
                row["block"] % 3
            ]
        # Median of ratios is 2. Ratio of medians is 4.
        stats = report.summarize(dict(smoke=False, control="A"), rows)
        self.assertEqual(stats["l1-0"]["ops_s"]["paired_pct"], 100)


class Sweep(unittest.TestCase):
    def run_sweep(self, smoke):
        def reply(target, tier, rate, count, core, clients=32, workers=2):
            self.assertEqual(target, (tier, workers))
            self.assertEqual(core, 5)
            return dict(
                verified=count,
                ops_s=100 * workers,
                p50=1,
                p95=2,
                p99=workers,
                p999=5,
                planned99=4,
                delay99=1,
                admission_us=10,
                handler_us=30,
                cpu_us=10,
                anonymous_kib=20,
                rss_kib=30,
                throttled_us=0,
                evictions=0,
            )

        def start(arm, tier, cores, workers):
            self.assertEqual((arm, cores), ("A", [3, 4]))
            return nullcontext((tier, workers))

        output = io.StringIO()
        with patch("measure.server", side_effect=start) as server, patch(
            "measure.sample", side_effect=reply
        ), redirect_stdout(output), patch("sys.stderr", io.StringIO()):
            measure.sweep([3, 4, 5], smoke)
        self.assertEqual(server.call_count, 4 if smoke else 16)
        return [json.loads(line) for line in output.getvalue().splitlines()]

    def test_sweep_order_counts_and_report(self):
        for smoke in (True, False):
            rows = self.run_sweep(smoke)
            self.assertEqual(len(rows), 56 if smoke else 224)
            self.assertEqual(sum(row["verified"] for row in rows), 14336 if smoke else 688128)
            pairs = [
                r["workers"]
                for r in rows
                if r["clients"] == 8 and r["rate"] == 0 and r["tier"] == "l1"
            ]
            self.assertEqual(pairs, [2, 3] if smoke else [2, 3, 3, 2, 3, 2, 2, 3])
            config = dict(
                smoke=smoke,
                sweep=True,
                node="test",
                arch="arm64",
                artifacts={"A": {"name": "base"}},
            )
            with tempfile.TemporaryDirectory() as root, redirect_stdout(io.StringIO()):
                path = Path(root)
                (path / "run.json").write_text(json.dumps(config))
                (path / "samples.jsonl").write_text("\n".join(map(json.dumps, rows)))
                report.write_report(path)
                self.assertFalse((path / "summary.json").exists())
                md = (path / "report.md").read_text(encoding="utf-8")
                self.assertEqual(md.count("200 → 300"), 0 if smoke else 28)

    def test_sweep_invalid_series_never_produces_a_report(self):
        rows = self.run_sweep(True)
        config = dict(smoke=True, artifacts={"A": {}})
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            for invalid in (rows[1:], rows + rows[:1]):
                with self.assertRaises(ValueError):
                    report.write_sweep(path, config, invalid)
            for key, value in (
                ("clients", 3),
                ("workers", 1),
                ("slot", 1),
                ("verified", 1),
                ("admission_us", -1),
                ("planned99", 1),
                ("delay99", 10),
                ("p99", 0),
                ("evictions", 1),
            ):
                with self.subTest(key=key), self.assertRaises(ValueError):
                    report.write_sweep(path, config, [{**rows[0], key: value}, *rows[1:]])
            self.assertFalse((path / "report.md").exists())

    def test_worker_limit_must_match_the_requested_value(self):
        with patch("measure.request", return_value="reddb_execution_active_limit 2\n"):
            with self.assertRaisesRegex(ValueError, "Expected 3"):
                measure.counters(Mock(), "l1", workers=3)


class Kubernetes(unittest.TestCase):
    def test_failed_create_never_deletes_anything(self):
        k = Mock(side_effect=subprocess.CalledProcessError(1, "create"))
        with self.assertRaises(subprocess.CalledProcessError):
            with run.temporary_pod(k, {}):
                self.fail("Unexpected pod")
        self.assertEqual(k.call_count, 1)

    def test_manifest_is_disposable_and_unprivileged(self):
        for arch in ("amd64", "arm64"):
            manifest = run.pod("sample", arch, b"test")
            self.assertNotIn("name", manifest["metadata"])
            spec = manifest["spec"]
            self.assertEqual(spec["nodeSelector"]["kubernetes.io/arch"], arch)
            self.assertFalse(spec["automountServiceAccountToken"])
            self.assertTrue(spec["securityContext"]["runAsNonRoot"])
            self.assertEqual(spec["restartPolicy"], "Never")
            self.assertGreater(spec["activeDeadlineSeconds"], 0)
            self.assertEqual(len(spec["volumes"]), 1)
            self.assertIn("emptyDir", spec["volumes"][0])
            for c in spec["containers"] + spec["initContainers"]:
                self.assertTrue(c["securityContext"]["readOnlyRootFilesystem"])
                self.assertFalse(c["securityContext"]["allowPrivilegeEscalation"])

    def test_cleanup_after_timeout_or_benchmark_error(self):
        pod = b'{"metadata":{"name":"sample","uid":"abc"}}'
        for wait in (subprocess.TimeoutExpired("wait", 10), b"ok"):
            k = Mock(side_effect=[pod, wait, pod, b"deleted"])
            with self.assertRaises((subprocess.TimeoutExpired, ValueError)):
                with run.temporary_pod(k, {}) as name:
                    self.assertEqual(name, "sample")
                    raise ValueError("bad response")
            self.assertEqual(k.call_args.args[:3], ("delete", "pod", "sample"))

    def test_never_delete_replacement(self):
        k = Mock(
            side_effect=[
                b'{"metadata":{"name":"sample","uid":"a"}}',
                b"ok",
                b'{"metadata":{"name":"sample","uid":"b"}}',
            ]
        )
        with self.assertRaisesRegex(RuntimeError, "UID"):
            with run.temporary_pod(k, {}):
                pass
        self.assertEqual(k.call_count, 3)

    @patch("run.subprocess.check_output")
    def test_require_release_digest_for_selected_architecture(self, gh):
        asset = dict(name="red-linux-aarch64", digest="sha256:" + "a" * 64)
        gh.return_value = json.dumps({"assets": [asset]})
        self.assertEqual(run.artifact("v1.2.3", "arm64")["sha256"], "a" * 64)
        with self.assertRaises(ValueError):
            run.artifact("v1.2.3", "amd64")
        asset["digest"] = None
        gh.return_value = json.dumps({"assets": [asset]})
        with self.assertRaises(ValueError):
            run.artifact("v1.2.3", "arm64")

    def test_never_execute_unverified_artifact(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(
            measure, "ROOT", Path(directory)
        ):
            (Path(directory) / "A").write_bytes(b"wrong")
            with patch("measure.subprocess.check_output") as execute:
                with self.assertRaisesRegex(ValueError, "SHA-256"):
                    measure.install("A", {"name": "example", "sha256": "0" * 64})
                execute.assert_not_called()


class Parser(unittest.TestCase):
    def setUp(self):
        rows = [
            dict(
                case=str(i),
                stage="parse",
                bytes=8,
                allocs=1,
                reallocs=0,
                requested_bytes=128,
                median_ns=45,
            )
            for i in range(60)
        ]
        self.a = dict(
            revision="first",
            cpu="cpu",
            platform="os",
            rustc="rustc",
            node="node",
            check=False,
            results=[dict(target="wasm32-wasip1", browser="firefox", version="1", rows=rows)],
        )
        self.b = copy.deepcopy(self.a)
        self.b["revision"] = "second"

    def test_match_by_case_and_stage(self):
        self.b["results"][0]["rows"][0]["allocs"] = 0
        self.b["results"][0]["rows"].reverse()
        rows = list(rql.compare(self.a, self.b, self.a))
        self.assertEqual(len(rows), 240)
        self.assertEqual(rows[0][-4:], (1, 0, -1, 0))

    def test_check_mode_has_only_allocation_metrics(self):
        self.a["check"] = self.b["check"] = True
        metrics = {row[6] for row in rql.compare(self.a, self.b)}
        self.assertEqual(metrics, set(rql.COUNTERS))

    def test_reject_mixed_hosts_versions_and_corrupt_suites(self):
        for field in ("cpu", "platform", "node", "rustc", "check"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                list(rql.compare(self.a, {**self.b, field: "other"}))
        with self.assertRaises(ValueError):
            list(rql.compare(self.a, self.b, self.b))
        suite = self.b["results"][0]
        for field in ("browser", "version", "target"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                list(rql.compare(self.a, {**self.b, "results": [{**suite, field: "other"}]}))
        for field, val in (
            ("case", "1"),
            ("stage", "other"),
            ("bytes", 20),
            ("allocs", -1),
            ("median_ns", 0),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                candidate = copy.deepcopy(self.b)
                candidate["results"][0]["rows"][0][field] = val
                list(rql.compare(self.a, candidate))
        suite["rows"].pop()
        with self.assertRaises(ValueError):
            list(rql.compare(self.a, self.b))


if __name__ == "__main__":
    unittest.main()
