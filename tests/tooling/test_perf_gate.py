#!/usr/bin/env python3
"""Regression tests for scripts/bench/perf_gate.py and scripts/bench/perf_gate.ps1.

Ensures every structural, latency, and throughput metric configured in the
performance gates matches `benches/baselines/audit_hotpaths_baseline.json` and
that missing or regressed metrics hard-fail instead of being silently skipped.
"""
from __future__ import annotations
import copy
import json
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts/bench"))
import compare_hotpaths  # noqa: E402
import perf_gate  # noqa: E402
class PerfGateContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        baseline_path = REPO_ROOT / "benches/baselines/audit_hotpaths_baseline.json"
        cls.baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
        cls.ps1_text = (REPO_ROOT / "scripts/bench/perf_gate.ps1").read_text(encoding="utf-8")
    def test_paired_order_excludes_warmup(self):
        with patch.object(compare_hotpaths, "run", side_effect=range(6)) as run:
            self.assertEqual(list(compare_hotpaths.collect("A", "B", 2)), [(2, 3), (5, 4)])
            self.assertEqual([c.args[0] for c in run.call_args_list], list("ABABBA"))
    def test_write_controls_keep_the_same_binary_control_separate(self):
        def sample(binary, probe):
            key = {"05": "insert_on_conflict_100_ops_ms", "06": "graph_edge_insert_1k_ms"}[probe]
            return {"latency": {key: {"A": 10, "B": 12}[binary]}}
        with patch.object(compare_hotpaths, "run", side_effect=sample) as run:
            results = compare_hotpaths.write_controls("A", "B", rounds=4)
        self.assertEqual(len(results), 2)
        for groups in results.values():
            self.assertEqual(groups, {"AA": [(10, 10)] * 4, "AB": [(10, 12)] * 4})
        self.assertEqual("".join(c.args[0] for c in run.call_args_list),
                         ("AB" + "AAAB" + "AABA" + "ABAA" + "BAAA") * 2)
    def paired_inputs(self):
        sample = copy.deepcopy(self.baseline)
        for key in compare_hotpaths.EXTRA:
            sample["latency"][key] = 100
        return [(copy.deepcopy(sample), copy.deepcopy(sample)) for _ in range(4)]
    def test_paired_comparison_checks_every_invariant_and_uses_medians(self):
        pairs = self.paired_inputs()
        pairs[0][1]["structural"]["value_bytes"] += 1
        pairs[0][1]["latency"]["cpu_s"] *= 10
        for _, candidate in pairs:
            candidate["latency"]["http_select_indexed_p99_us"] += 1
            candidate["latency"]["peak_rss_mib"] += 1
        _, failures, warnings = compare_hotpaths.compare(pairs, 0)
        self.assertEqual(len(failures), 1)
        self.assertIn("pair 1", failures[0])
        self.assertEqual(len(warnings), 2)
        self.assertTrue(any("P99" in w for w in warnings))
        self.assertTrue(any("memory" in w for w in warnings))
    def test_paired_comparison_rejects_partial_or_invalid_data(self):
        for key, bad in [("cpu_s", 0), ("peak_rss_mib", None), ("http_select_indexed_p95_us", float("nan"))]:
            pairs = self.paired_inputs()
            pairs[0][0]["latency"][key] = bad
            with self.assertRaisesRegex(ValueError, key):
                compare_hotpaths.compare(pairs, 0)
        pairs = self.paired_inputs()
        pairs[1][1]["structural"]["growing_segment_should_seal"] = False
        with self.assertRaisesRegex(ValueError, "growing_segment_should_seal"):
            compare_hotpaths.compare(pairs, 0)
    def test_all_python_gate_keys_exist_in_baseline(self) -> None:
        struct_keys = set(self.baseline["structural"].keys())
        lat_keys = set(self.baseline["latency"].keys())
        tp_keys = set(self.baseline["throughput"].keys())
        for key, label, _ in perf_gate.STRUCTURAL_LOWER_BETTER:
            self.assertIn(key, struct_keys, f"missing structural key {key} ({label})")
        self.assertIn("growing_segment_should_seal", struct_keys)
        for key, label in perf_gate.LATENCY_LOWER_BETTER:
            self.assertIn(key, lat_keys, f"missing latency key {key} ({label})")
        for key, label in perf_gate.THROUGHPUT_HIGHER_BETTER:
            self.assertIn(key, tp_keys, f"missing throughput key {key} ({label})")
    def test_python_and_powershell_gate_keys_stay_identical(self) -> None:
        ps1_keys = set(re.findall(r'Key\s*=\s*"([^"]+)"', self.ps1_text))
        py_keys = (
            {k for k, _, _ in perf_gate.STRUCTURAL_LOWER_BETTER}
            | {k for k, _ in perf_gate.LATENCY_LOWER_BETTER}
            | {k for k, _ in perf_gate.THROUGHPUT_HIGHER_BETTER}
        )
        self.assertEqual(py_keys, ps1_keys)
    def test_baseline_against_itself_passes_with_zero_failures(self) -> None:
        lines, md_rows, hard_failures, timing_warnings = perf_gate.evaluate_gate(
            self.baseline, copy.deepcopy(self.baseline), strict_timing=True
        )
        self.assertEqual(hard_failures, [])
        self.assertEqual(timing_warnings, [])
        expected_rows = (
            len(perf_gate.STRUCTURAL_LOWER_BETTER)
            + len(perf_gate.LATENCY_LOWER_BETTER)
            + len(perf_gate.THROUGHPUT_HIGHER_BETTER)
        )
        self.assertEqual(len(md_rows), expected_rows)
        self.assertEqual(len(lines), expected_rows)
    def test_missing_structural_latency_or_throughput_metric_hard_fails(self) -> None:
        for section, key in [
            ("structural", "value_bytes"),
            ("latency", "where_rid_in_20k_p50_us"),
            ("throughput", "entity_cache_6t_ops_per_sec"),
        ]:
            mutated = copy.deepcopy(self.baseline)
            del mutated[section][key]
            _, _, hard_failures, _ = perf_gate.evaluate_gate(self.baseline, mutated)
            self.assertTrue(
                any(key in failure for failure in hard_failures),
                f"expected hard failure for missing {section}.{key}, got {hard_failures}",
            )
    def test_structural_regression_hard_fails(self) -> None:
        mutated = copy.deepcopy(self.baseline)
        mutated["structural"]["value_bytes"] = self.baseline["structural"]["value_bytes"] + 8
        _, _, hard_failures, _ = perf_gate.evaluate_gate(self.baseline, mutated)
        self.assertEqual(len(hard_failures), 1)
        self.assertIn("Value size (B)", hard_failures[0])
if __name__ == "__main__":
    unittest.main()
