#!/usr/bin/env python3
"""RedDB Performance & Space Truth Gate (cross-platform CI + local runner).

Three-stage gate mirroring scripts/bench/perf_gate.ps1:
  Stage 1: Anti-gaming Truth Suite (`perf_and_space_truth --release --test-threads=1`)
  Stage 2: Hot-path release benchmark (`audit_hotpaths_bench --json ...`)
  Stage 3: Deterministic structural + timing delta check against
           `benches/baselines/audit_hotpaths_baseline.json`.
"""
from __future__ import annotations
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any
STRUCTURAL_LOWER_BETTER = [
    ("value_bytes", "Value size (B)", 0.0),
    ("entity_data_bytes", "EntityData size (B)", 0.0),
    ("unified_entity_bytes", "UnifiedEntity size (B)", 0.0),
    ("turboquant_10k_128d_ram_bytes", "TurboQuant 10k x 128d RAM (B)", 2.0),
    ("rdb_10k_rows_bytes_per_row", "Paged .rdb file bytes/row (10k)", 5.0),
    ("rdb_embedded_10k_rows_bytes_per_row", "Embedded .rdb file bytes/row", 5.0),
    ("rdb_embedded_snapshot_bytes_per_row", "Embedded RER3 snap bytes/row", 5.0),
    ("dwb_fsyncs_per_frame", "Guarded DWB fsyncs/frame", 0.0),
    ("where_rid_in_rows_scanned", "WHERE rid IN rows_scanned", 0.0),
]
LATENCY_LOWER_BETTER = [
    ("sealed_count_no_time_filter_p50_ms", "02a Sealed COUNT no-time p50 (ms)"),
    ("sealed_count_with_time_filter_p50_ms", "02b Sealed COUNT w/time p50 (ms)"),
    ("http_select_1_p50_us", "03a HTTP SELECT 1 p50 (us)"),
    ("http_select_indexed_p50_us", "03b HTTP indexed SELECT p50 (us)"),
    ("where_rid_in_20k_p50_us", "04  WHERE rid IN 20k p50 (us)"),
    ("insert_on_conflict_100_ops_ms", "05  ON CONFLICT 100 ops (ms)"),
    ("graph_edge_insert_1k_ms", "06  Graph 1k edge insert (ms)"),
    ("rql_parse_multi_avg_us", "09  RQL parse_multi avg (us)"),
    ("turboquant_search_10k_p50_us", "10  TurboQuant 10k p50 (us)"),
    ("growing_segment_bulk_25k_p50_ms", "11  GrowingSegment 25k p50 (ms)"),
    ("http_authed_session_p50_us", "12a HTTP auth session p50 (us)"),
    ("http_authed_apikey_p50_us", "12b HTTP auth API key p50 (us)"),
    ("http_select_1000_rows_p50_ms", "15  HTTP SELECT 1k rows p50 (ms)"),
    ("groupby_high_card_150k_p50_ms", "19  GROUP BY 150k/50k p50 (ms)"),
    ("hash_join_25k_p50_ms", "20  HASH JOIN 25k x 25k p50 (ms)"),
]
THROUGHPUT_HIGHER_BETTER = [
    ("entity_cache_6t_ops_per_sec", "07  EntityCache 6t (ops/s)"),
    ("page_cache_6t_ops_per_sec", "08  PageCache 6t (ops/s)"),
    ("turboquant_6t_qps", "13  TurboQuant 6t RwLock (q/s)"),
    ("redwire_owned_frames_per_sec", "14  RedWire owned decode (fr/s)"),
]
def run_cmd(cmd: list[str], cwd: Path, env: dict[str, str] | None = None) -> None:
    print(f"$ {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=str(cwd), env=env)
    if proc.returncode != 0:
        sys.exit(proc.returncode)
def fmt_pct(pct: float) -> str:
    if pct == 0.0:
        return "0.0%"
    return f"{pct:+.1f}%"
def evaluate_gate(
    baseline: dict[str, Any],
    current: dict[str, Any],
    *,
    max_latency_regression_pct: float = 25.0,
    strict_timing: bool = False,
) -> tuple[list[str], list[str], list[str], list[str]]:
    """Compare benchmark JSON against baseline without silent metric skips.

    Returns `(lines, md_rows, hard_failures, timing_warnings)`.
    """
    lines: list[str] = []
    hard_failures: list[str] = []
    timing_warnings: list[str] = []
    md_rows: list[str] = []
    b_struct = baseline.get("structural", {})
    c_struct = current.get("structural", {})
    for key, label, max_pct in STRUCTURAL_LOWER_BETTER:
        b_val = b_struct.get(key)
        c_val = c_struct.get(key)
        if b_val is None or c_val is None:
            missing_in = []
            if b_val is None:
                missing_in.append("baseline")
            if c_val is None:
                missing_in.append("current")
            hard_failures.append(
                f"missing structural metric '{key}' ({label}) in {' and '.join(missing_in)}"
            )
            lines.append(f"{label:<40} {'MISSING':>14} {'MISSING':>14} {'n/a':>10}  FAIL (missing)")
            md_rows.append(f"| {label} | `MISSING` | `MISSING` | `n/a` | FAIL (missing) |")
            continue
        b_num, c_num = float(b_val), float(c_val)
        if b_num == 0.0:
            pct = 0.0 if c_num == 0.0 else 100.0
        else:
            pct = ((c_num - b_num) / b_num) * 100.0
        if pct > max_pct + 1e-9:
            status = "FAIL (structural)"
            hard_failures.append(
                f"{label}: {b_num:g} -> {c_num:g} ({fmt_pct(pct)}, max +{max_pct:g}%)"
            )
        elif c_num < b_num:
            status = "IMPROVED"
        else:
            status = "OK"
        lines.append(f"{label:<40} {b_num:>14,.2f} {c_num:>14,.2f} {fmt_pct(pct):>10}  {status}")
        md_rows.append(f"| {label} | `{b_num:,.2f}` | `{c_num:,.2f}` | `{fmt_pct(pct)}` | {status} |")
    if c_struct.get("growing_segment_should_seal") is not True:
        hard_failures.append("growing_segment_should_seal must be true (flat-segment seal regression)")
        lines.append(
            f"{'GrowingSegment should_seal':<40} {'true':>14} {str(c_struct.get('growing_segment_should_seal')):>14} {'n/a':>10}  FAIL (bug)"
        )
    b_lat = baseline.get("latency", {})
    c_lat = current.get("latency", {})
    for key, label in LATENCY_LOWER_BETTER:
        b_val = b_lat.get(key)
        c_val = c_lat.get(key)
        if b_val is None or c_val is None:
            missing_in = []
            if b_val is None:
                missing_in.append("baseline")
            if c_val is None:
                missing_in.append("current")
            hard_failures.append(
                f"missing latency metric '{key}' ({label}) in {' and '.join(missing_in)}"
            )
            lines.append(f"{label:<40} {'MISSING':>14} {'MISSING':>14} {'n/a':>10}  FAIL (missing)")
            md_rows.append(f"| {label} | `MISSING` | `MISSING` | `n/a` | FAIL (missing) |")
            continue
        b_num, c_num = float(b_val), float(c_val)
        pct = ((c_num - b_num) / b_num) * 100.0 if b_num != 0.0 else 0.0
        if pct > max_latency_regression_pct:
            status = "FAIL (latency)" if strict_timing else "WARN (latency)"
            timing_warnings.append(f"{label}: {fmt_pct(pct)} ({b_num:.2f} -> {c_num:.2f})")
        elif pct < -5.0:
            status = "FASTER"
        else:
            status = "OK"
        lines.append(f"{label:<40} {b_num:>14,.2f} {c_num:>14,.2f} {fmt_pct(pct):>10}  {status}")
        md_rows.append(f"| {label} | `{b_num:,.2f}` | `{c_num:,.2f}` | `{fmt_pct(pct)}` | {status} |")
    b_tp = baseline.get("throughput", {})
    c_tp = current.get("throughput", {})
    for key, label in THROUGHPUT_HIGHER_BETTER:
        b_val = b_tp.get(key)
        c_val = c_tp.get(key)
        if b_val is None or c_val is None:
            missing_in = []
            if b_val is None:
                missing_in.append("baseline")
            if c_val is None:
                missing_in.append("current")
            hard_failures.append(
                f"missing throughput metric '{key}' ({label}) in {' and '.join(missing_in)}"
            )
            lines.append(f"{label:<40} {'MISSING':>14} {'MISSING':>14} {'n/a':>10}  FAIL (missing)")
            md_rows.append(f"| {label} | `MISSING` | `MISSING` | `n/a` | FAIL (missing) |")
            continue
        b_num, c_num = float(b_val), float(c_val)
        pct = ((c_num - b_num) / b_num) * 100.0 if b_num != 0.0 else 0.0
        if pct < -max_latency_regression_pct:
            status = "FAIL (throughput)" if strict_timing else "WARN (throughput)"
            timing_warnings.append(f"{label}: {fmt_pct(pct)} ({b_num:.0f} -> {c_num:.0f})")
        elif pct > 5.0:
            status = "FASTER"
        else:
            status = "OK"
        lines.append(f"{label:<40} {b_num:>14,.0f} {c_num:>14,.0f} {fmt_pct(pct):>10}  {status}")
        md_rows.append(f"| {label} | `{b_num:,.0f}` | `{c_num:,.0f}` | `{fmt_pct(pct)}` | {status} |")
    return lines, md_rows, hard_failures, timing_warnings
def main() -> int:
    parser = argparse.ArgumentParser(description="RedDB Performance & Space Truth Gate")
    parser.add_argument(
        "--baseline",
        default="benches/baselines/audit_hotpaths_baseline.json",
        help="Path to committed baseline JSON relative to repo root",
    )
    parser.add_argument(
        "--output",
        default="target/audit_hotpaths_latest.json",
        help="Path to write latest benchmark JSON relative to repo root",
    )
    parser.add_argument("--skip-truth-suite", action="store_true")
    parser.add_argument("--skip-bench", action="store_true")
    parser.add_argument("--update-baseline", action="store_true")
    parser.add_argument("--strict-timing", action="store_true")
    parser.add_argument("--max-latency-regression-pct", type=float, default=25.0)
    args = parser.parse_args()
    repo_root = Path(__file__).resolve().parents[2]
    baseline_path = repo_root / args.baseline
    output_path = repo_root / args.output
    print("=== RedDB Performance & Space Truth Gate ===")
    print(f"Workspace: {repo_root}")
    if not args.skip_truth_suite:
        print("\n[Stage 1/3] Running anti-gaming truth & regression suites (--release)...", flush=True)
        run_cmd(
            [
                "cargo",
                "test",
                "-p",
                "reddb-io-server",
                "--test",
                "server_storage_wal",
                "perf_and_space_truth::",
                "--release",
                "--",
                "--test-threads=1",
                "--nocapture",
            ],
            cwd=repo_root,
        )
        run_cmd(
            [
                "cargo",
                "test",
                "-p",
                "reddb-io-server",
                "--test",
                "server_sql_query",
                "hotfix_and_wave_regressions::",
                "--release",
                "--",
                "--test-threads=1",
                "--nocapture",
            ],
            cwd=repo_root,
        )
        run_cmd(
            [
                "cargo", "test", "--locked", "--release", "--test", "grouped_analytics_metrics",
                "metrics_scrape", "--", "--nocapture", "--test-threads=1",
            ],
            cwd=repo_root,
        )
        print("[Stage 1/3] Truth & regression suites PASSED.", flush=True)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if not args.skip_bench:
        print(f"\n[Stage 2/3] Running audit_hotpaths_bench (--release) -> {args.output}", flush=True)
        env = os.environ.copy()
        env["REDDB_BENCH_JSON"] = str(output_path)
        run_cmd(
            ["cargo", "bench", "-p", "reddb-io-server", "--bench", "audit_hotpaths_bench"],
            cwd=repo_root,
            env=env,
        )
    if not output_path.is_file():
        print(f"ERROR: benchmark JSON not found at {output_path}", file=sys.stderr)
        return 1
    if args.update_baseline:
        baseline_path.parent.mkdir(parents=True, exist_ok=True)
        baseline_path.write_text(output_path.read_text(encoding="utf-8"), encoding="utf-8")
        print(f"\nUpdated baseline at: {baseline_path}")
        return 0
    if not baseline_path.is_file():
        print(
            f"ERROR: baseline not found at {baseline_path}. Run with --update-baseline first.",
            file=sys.stderr,
        )
        return 1
    baseline: dict[str, Any] = json.loads(baseline_path.read_text(encoding="utf-8"))
    current: dict[str, Any] = json.loads(output_path.read_text(encoding="utf-8"))
    print(f"\n[Stage 3/3] Comparing against baseline: {args.baseline}")
    header = f"{'Metric':<40} {'Baseline':>14} {'Current':>14} {'Delta':>10}  Status"
    print(header)
    print("-" * len(header))
    lines, md_rows, hard_failures, timing_warnings = evaluate_gate(
        baseline,
        current,
        max_latency_regression_pct=args.max_latency_regression_pct,
        strict_timing=args.strict_timing,
    )
    for line in lines:
        print(line)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write("## RedDB Performance & Space Truth Gate\n\n")
            fh.write("| Metric | Baseline | Current | Delta | Status |\n")
            fh.write("|---|---:|---:|---:|---|\n")
            for row in md_rows:
                fh.write(row + "\n")
            fh.write("\n")
    print()
    if hard_failures:
        print(f"HARD FAILURES ({len(hard_failures)}):", file=sys.stderr)
        for item in hard_failures:
            print(f"  - {item}", file=sys.stderr)
        return 1
    if timing_warnings:
        print(f"TIMING REGRESSIONS > {args.max_latency_regression_pct:g}% ({len(timing_warnings)}):")
        for item in timing_warnings:
            print(f"  - {item}")
        if args.strict_timing:
            return 1
    print("Gate PASSED.")
    return 0
if __name__ == "__main__":
    sys.exit(main())
