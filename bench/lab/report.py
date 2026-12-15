"""Validate a complete series before rendering paired cache measurements."""
import argparse
from collections import defaultdict
import csv
import itertools
import json
import math
from pathlib import Path
from statistics import median
import sys


def summarize(config, rows):
    if type(config["smoke"]) is not bool or config["control"] not in ("A", "B"):
        raise ValueError("Invalid mode or control")
    grouped = defaultdict(dict)
    slots = set()
    smoke = config["smoke"]
    blocks = 1 if smoke else 18
    expected = set(itertools.product(("l1", "l2"), (0, 1536), range(blocks), "ABC"))
    for row in rows:
        tier, rate, block, arm = key = tuple(row[k] for k in ("tier", "rate", "block", "arm"))
        if key not in expected:
            raise ValueError(f"Unexpected or duplicate sample {key}")
        expected.remove(key)
        slot = (tier, rate, block, row["slot"])
        if slot in slots or row["slot"] not in (0, 1, 2):
            raise ValueError("Invalid execution order")
        slots.add(slot)
        if row["verified"] != (256 if smoke else 4096 if rate else 8192):
            raise ValueError("Incomplete reply count")
        if not (0 < row["p50"] <= row["p95"] <= row["p99"] <= row["p999"]):
            raise ValueError("Invalid latency percentiles")
        if not all(math.isfinite(x) for x in row.values() if isinstance(x, float)):
            raise ValueError("Non-finite measurement")
        if any(row[k] < 0 for k in ("cpu_us", "throttled_us", "delay99", "anonymous_kib")):
            raise ValueError("Negative counter")
        if row["ops_s"] <= 0 or row["evictions"] < 0 or (tier == "l1" and row["evictions"]):
            raise ValueError("Invalid throughput or cache state")
        grouped[tier, rate, block][arm] = row
    if expected:
        raise ValueError(f"Missing {len(expected)} samples")

    summary = {}
    for tier, rate in itertools.product(("l1", "l2"), (1536, 0)):
        groups = [grouped[tier, rate, i] for i in range(blocks)]
        if not smoke:
            order = [tuple(sorted(g, key=lambda a: g[a]["slot"])) for g in groups]
            if any(order.count(seq) != 3 for seq in itertools.permutations("ABC")):
                raise ValueError("Unbalanced comparison")
        cell = {
            "blocks": blocks,
            "throttled_blocks": sum(any(r["throttled_us"] for r in g.values()) for g in groups),
        }
        for metric in (
            "p50",
            "p95",
            "p99",
            "ops_s",
            "cpu_us",
            "anonymous_kib",
            "rss_kib",
            "planned99",
            "delay99",
            "evictions",
        ):
            values = {a: [g[a][metric] for g in groups] for a in "ABC"}
            result = {a: median(x) for a, x in values.items()}
            if not smoke and metric in ("p99", "ops_s"):
                changes = [100 * (b / a - 1) for a, b in zip(values["A"], values["B"])]
                noise = [
                    abs(100 * (c / ref - 1))
                    for c, ref in zip(values["C"], values[config["control"]])
                ]
                result.update(
                    paired_pct=median(changes),
                    control_abs_pct=median(noise),
                    lower=sum(delta < 0 for delta in changes),
                )
            cell[metric] = result
        summary[f"{tier}-{rate}"] = cell
    return summary


def write_report(path):
    config = json.loads((path / "run.json").read_bytes())
    rows = [json.loads(line) for line in (path / "samples.jsonl").read_bytes().splitlines()]
    summary = summarize(config, rows)
    total = sum(r["verified"] for r in rows)
    result = {"run": config, "verified": total, "scenarios": summary}
    (path / "summary.json").write_text(
        json.dumps(result, indent=2, allow_nan=False), encoding="utf-8"
    )
    title = "Smoke only" if config["smoke"] else "Paired benchmark"
    lines = [
        f"# {title} · HTTP GET 4 KiB",
        "",
        f"{config['node']} · {config['arch']} · {total:,} replies verified",
        f"A = {config['artifacts']['A']['name']} · B = {config['artifacts']['B']['name']} "
        f"· C repeats {config['control']}",
        "",
    ]
    if not config["smoke"]:
        lines.extend(
            [
                "Medians A → B. Deltas use paired blocks. Noise is the median absolute "
                "p99 change between copies of the same binary.",
                "",
                "| Tier / offered GET/s | p50 ms | p95 ms | p99 ms | Paired p99 | Noise | GET/s | "
                "Paired GET/s | CPU µs/GET | Anonymous KiB | Throttled blocks |",
                "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for key, cell in summary.items():

            def pair(metric, places=3):
                return " → ".join(f"{cell[metric][a]:.{places}f}" for a in "AB")

            tier, rate = key.split("-")
            lines.append(
                f"| {tier.upper()} / {rate if rate != '0' else 'max'} | {pair('p50')} | "
                f"{pair('p95')} | {pair('p99')} | {cell['p99']['paired_pct']:+.1f}% | "
                f"{cell['p99']['control_abs_pct']:.1f}% | {pair('ops_s', 0)} | "
                f"{cell['ops_s']['paired_pct']:+.1f}% | {pair('cpu_us', 1)} | "
                f"{pair('anonymous_kib', 0)} | {cell['throttled_blocks']}/{cell['blocks']} |"
            )
    (path / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{total:,} replies verified. See {path / 'report.md'}")


def history(directory, output):
    writer = csv.writer(output)
    writer.writerow(
        [
            "started",
            "node",
            "arch",
            "driver",
            "scenario",
            "base",
            "candidate",
            "base_sha256",
            "candidate_sha256",
            "control",
            "blocks",
            "throttled_blocks",
            "base_p99_ms",
            "candidate_p99_ms",
            "paired_p99_pct",
            "noise_pct",
            "base_get_s",
            "candidate_get_s",
            "paired_get_pct",
            "base_cpu_us",
            "candidate_cpu_us",
            "base_anon_kib",
            "candidate_anon_kib",
        ]
    )
    reports = [json.loads(file.read_bytes()) for file in directory.glob("*/summary.json")]
    for report in sorted(reports, key=lambda data: data["run"]["started"]):
        run = report["run"]
        if run["smoke"]:
            continue
        a, b = run["artifacts"]["A"], run["artifacts"]["B"]
        for key, cell in report["scenarios"].items():
            p99, ops = cell["p99"], cell["ops_s"]
            writer.writerow(
                [
                    run["started"],
                    run["node"],
                    run["arch"],
                    run["runtime"]["driver"],
                    key,
                    a["name"],
                    b["name"],
                    a["sha256"],
                    b["sha256"],
                    run["control"],
                    cell["blocks"],
                    cell["throttled_blocks"],
                    p99["A"],
                    p99["B"],
                    p99["paired_pct"],
                    p99["control_abs_pct"],
                    ops["A"],
                    ops["B"],
                    ops["paired_pct"],
                    cell["cpu_us"]["A"],
                    cell["cpu_us"]["B"],
                    cell["anonymous_kib"]["A"],
                    cell["anonymous_kib"]["B"],
                ]
            )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path)
    cli.add_argument("--history", action="store_true", help="Export child runs as CSV")
    args = cli.parse_args()
    if args.history:
        history(args.directory, sys.stdout)
    else:
        write_report(args.directory)
