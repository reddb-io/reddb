#!/usr/bin/env python3
"""Regression tests for scripts/perf_gate.py and scripts/perf_gate.ps1.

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

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import perf_gate  # noqa: E402


class PerfGateContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        baseline_path = REPO_ROOT / "benches/baselines/audit_hotpaths_baseline.json"
        cls.baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
        cls.ps1_text = (REPO_ROOT / "scripts/perf_gate.ps1").read_text(encoding="utf-8")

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
