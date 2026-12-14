"""Compare two builds of the same audit_hotpaths_bench on one machine."""
import argparse
import json
import math
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile

from perf_gate import (
    LATENCY_LOWER_BETTER, STRUCTURAL_LOWER_BETTER, THROUGHPUT_HIGHER_BETTER, evaluate_gate,
)

EXTRA = {
    "cpu_s": "Suite CPU (s)",
    "peak_rss_mib": "Suite peak resident memory (MiB)",
    "http_select_indexed_p95_us": "Indexed HTTP SELECT P95 (us)",
    "http_select_indexed_p99_us": "Indexed HTTP SELECT P99 (us)",
}


def run(binary, probe=None):
    # GNU time measures this child alone, including its threads. Never time Cargo.
    with tempfile.TemporaryDirectory() as tmp:
        result, usage = Path(tmp) / "metrics.json", Path(tmp) / "usage"
        env = dict(os.environ, LC_ALL="C", REDDB_BENCH_JSON=str(result))
        if probe is None:
            env.pop("REDDB_BENCH_FILTER", None)
        else:
            env["REDDB_BENCH_FILTER"] = probe
        subprocess.run(["/usr/bin/time", "-f", "%U %S %M", "-o", usage, binary],
                       check=True, cwd=tmp, env=env, timeout=300)
        user, system, rss = map(float, usage.read_text().split())
        sample = json.loads(result.read_text())
        sample["latency"].update(cpu_s=user + system, peak_rss_mib=rss / 1024)
        return sample


def summarize(samples):
    # Validate every round before taking medians. A missing value or broken
    # invariant must not be hidden by five healthy runs.
    for sample in samples:
        if sample["structural"]["growing_segment_should_seal"] is not True:
            raise ValueError("growing_segment_should_seal failed")
        for section, keys in (
            ("latency", [k for k, _ in LATENCY_LOWER_BETTER] + list(EXTRA)),
            ("throughput", [k for k, _ in THROUGHPUT_HIGHER_BETTER]),
        ):
            for key in keys:
                value = sample[section][key]
                if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                    raise ValueError(f"invalid {key}: {value}")
    return {section: {key: median(s[section][key] for s in samples)
                      for key in samples[0][section]}
            for section in ("latency", "throughput")}


def compare(pairs, tolerance):
    base, candidate = [summarize(side) for side in zip(*pairs)]
    failures = []
    for i, pair in enumerate(pairs, 1):
        a, b = (s["structural"] for s in pair)
        for key, _, _ in STRUCTURAL_LOWER_BETTER:
            for value in (a[key], b[key]):
                if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                    raise ValueError(f"invalid {key}: {value}")
        base["structural"], candidate["structural"] = a, b
        _, rows, errors, warnings = evaluate_gate(base, candidate, max_latency_regression_pct=tolerance)
        failures.extend(f"pair {i}: {err}" for err in errors)
    for key, label in EXTRA.items():
        a, b = base["latency"][key], candidate["latency"][key]
        change = 100 * (b / a - 1)
        status = "REVIEW" if change > tolerance else "OK"
        if change > tolerance:
            warnings.append(f"{label}: {change:+.2f}%")
        rows.append(f"| {label} | {a:.3f} | {b:.3f} | {change:+.2f}% | {status} |")
    return rows, failures, warnings


def collect(base, candidate, count):
    # One discarded warm-up for each binary, followed by AB, BA, AB, BA...
    run(base)
    run(candidate)
    for index in range(count):
        if index % 2:
            b, a = run(candidate), run(base)
        else:
            a, b = run(base), run(candidate)
        yield a, b


def write_controls(base, candidate, rounds=24):
    """Interleave same-binary controls and candidate pairs for the two write probes."""
    results = {}
    for probe, key in (("05", "insert_on_conflict_100_ops_ms"), ("06", "graph_edge_insert_1k_ms")):
        def measure(binary):
            value = run(binary, probe)["latency"][key]
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"invalid {key}: {value}")
            return value

        measure(base)
        measure(candidate)
        groups = results[key] = {"AA": [], "AB": []}
        # Balance both the order of groups and the order of binaries within each group.
        for i in range(rounds):
            order = ("AA", "AB") if i % 4 < 2 else ("AB", "AA")
            for group in order:
                other = base if group == "AA" else candidate
                if i % 2:
                    b, a = measure(other), measure(base)
                else:
                    a, b = measure(base), measure(other)
                groups[group].append((a, b))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--write-controls", type=Path, help="save isolated A/A and A/B write samples")
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--tolerance-pct", type=float, default=0.0)
    parser.add_argument("--strict-timing", action="store_true")
    args = parser.parse_args()
    if args.pairs < 2 or args.pairs % 2:
        parser.error("use a positive even pair count for balanced ordering")
    if not math.isfinite(args.tolerance_pct) or args.tolerance_pct < 0:
        parser.error("invalid tolerance")
    if args.write_controls and args.write_controls.resolve() == args.output.resolve():
        parser.error("use separate files for full and isolated measurements")
    if args.base.samefile(args.candidate):
        parser.error("expected two distinct builds")
    base, candidate = args.base.resolve(), args.candidate.resolve()
    pairs = list(collect(base, candidate, args.pairs))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(pairs, indent=2), encoding="utf-8")
    rows, failures, warnings = compare(pairs, args.tolerance_pct)
    report = "\n".join([
        f"## Hot paths across {args.pairs} pairs",
        "Medians for timing and memory. Structural values below show the last pair.",
        "Every pair is checked. Positive CPU, memory or latency deltas need review.",
        "", "| Metric | Base | Candidate | Delta | Status |", "|---|---:|---:|---:|---|",
        *rows, "", *[f"- {msg}" for msg in failures + warnings],
    ])
    if args.write_controls:
        args.write_controls.parent.mkdir(parents=True, exist_ok=True)
        controls = write_controls(base, candidate)
        args.write_controls.write_text(json.dumps(controls, indent=2), encoding="utf8")
        report += "\n\n## Isolated writes (diagnostic)\n"
        for key, groups in controls.items():
            for group, samples in groups.items():
                changes = [100 * (b / a - 1) for a, b in samples]
                slower = sum(d > 0 for d in changes)
                report += (f"\n- {key} {group} median paired delta {median(changes):+.2f}%"
                           f" (slower in {slower}/{len(changes)})")
    print(report)
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(path, "a", encoding="utf8") as out:
            print(report, file=out)
    return int(bool(failures or (args.strict_timing and warnings)))


if __name__ == "__main__":
    sys.exit(main())
