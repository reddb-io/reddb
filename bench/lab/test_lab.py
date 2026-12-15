"""Offline contracts only. No Kubernetes, releases, clock or throughput dependency."""
import copy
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


class Series(unittest.TestCase):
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
            self.assertEqual(rows[0]["candidate_anon_kib"], "200.0")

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
