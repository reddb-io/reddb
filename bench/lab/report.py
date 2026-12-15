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


def validate_sample(row, count, require_http=False):
    if row["verified"] != count:
        raise ValueError("Incomplete reply count")
    if not (0 < row["p50"] <= row["p95"] <= row["p99"] <= row["p999"]):
        raise ValueError("Invalid latency percentiles")
    if not all(math.isfinite(x) for x in row.values() if isinstance(x, float)):
        raise ValueError("Non-finite measurement")
    if any(row[k] < 0 for k in ("cpu_us", "throttled_us", "delay99", "anonymous_kib", "rss_kib")):
        raise ValueError("Negative counter")
    if require_http or "handler_us" in row or "admission_us" in row:
        if min(row.get("handler_us", -1), row.get("admission_us", -1)) < 0:
            raise ValueError("Incomplete HTTP accounting")
    if row["ops_s"] <= 0 or row["evictions"] < 0 or (row["tier"] == "l1" and row["evictions"]):
        raise ValueError("Invalid throughput or cache state")


def summarize(config, rows):
    if type(config["smoke"]) is not bool or config["control"] not in ("A", "B"):
        raise ValueError("Invalid mode or control")
    grouped = defaultdict(dict)
    slots = set()
    smoke = config["smoke"]
    blocks = 1 if smoke else 18
    http_samples = 0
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
        validate_sample(row, 256 if smoke else 4096 if rate else 8192)
        http_samples += "handler_us" in row
        grouped[tier, rate, block][arm] = row
    if expected:
        raise ValueError(f"Missing {len(expected)} samples")
    if http_samples not in (0, len(slots)):
        raise ValueError("Mixed HTTP accounting modes")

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
        metrics = (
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
        )
        if http_samples:
            metrics += ("admission_us", "handler_us")
        for metric in metrics:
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


def write_sweep(path, config, rows):
    smoke = config["smoke"]
    if type(smoke) is not bool or set(config["artifacts"]) != {"A"}:
        raise ValueError("Expected a single build for the sweep")
    blocks = range(1 if smoke else 4)
    cases = list(itertools.product(("l1", "l2"), (1536, 0), (1, 2, 4, 8, 16, 32, 64)))
    expected = set(itertools.product(cases, blocks, (2, 3)))
    samples = {}
    for row in rows:
        case = row["tier"], row["rate"], row["clients"]
        block, workers = row["block"], row["workers"]
        key = case, block, workers
        if key not in expected:
            raise ValueError(f"Unexpected or duplicate sweep sample {key}")
        expected.remove(key)
        order = (2, 3) if block in (0, 3) else (3, 2)
        if row["slot"] != order.index(workers):
            raise ValueError("Invalid sweep order")
        if row["planned99"] < max(row["p99"], row["delay99"]):
            raise ValueError("Scheduled latency cannot be less than send lag or reply latency")
        validate_sample(row, 256 if smoke else 2048 if row["rate"] else 4096, require_http=True)
        samples[key] = row
    if expected:
        raise ValueError(f"Missing {len(expected)} sweep samples")
    total = sum(r["verified"] for r in rows)
    title = "Smoke only" if smoke else "Execution worker sweep"
    lines = [
        f"# {title} · HTTP GET 4 KiB",
        "",
        f"{config['node']} · {config['arch']} · {config['artifacts']['A']['name']} · {total:,} replies verified",
    ]
    if not smoke:
        lines += [
            "",
            "Medians across four restarts, 2 → 3 execution workers on the same two CPUs. "
            "Admission and HTTP are window means including warmup and metrics traffic. "
            "At high concurrency burst warmups can dominate admission even at fixed rate.",
            "",
            "| Tier / offered GET/s | Clients | GET/s | p99 ms | Lag p99 ms | Scheduled p99 ms | "
            "Admission µs | HTTP µs | CPU µs/GET | Anonymous KiB | Throttled pairs |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for case in cases:
            tier, rate, clients = case

            def pair(metric, digits):
                return " → ".join(
                    f"{median(samples[case, b, w][metric] for b in blocks):.{digits}f}"
                    for w in (2, 3)
                )

            throttled = sum(
                any(samples[case, b, w]["throttled_us"] for w in (2, 3)) for b in blocks
            )
            lines.append(
                f"| {tier.upper()} / {rate or 'max'} | {clients} | {pair('ops_s', 0)} | "
                f"{pair('p99', 3)} | {pair('delay99', 3)} | {pair('planned99', 3)} | "
                f"{pair('admission_us', 1)} | "
                f"{pair('handler_us', 1)} | {pair('cpu_us', 1)} | {pair('anonymous_kib', 0)} | {throttled}/4 |"
            )
    (path / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{total:,} replies verified. See {path / 'report.md'}")


def write_report(path):
    config = json.loads((path / "run.json").read_bytes())
    rows = [json.loads(line) for line in (path / "samples.jsonl").read_bytes().splitlines()]
    if config.get("sweep"):
        return write_sweep(path, config, rows)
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
        lines.extend(
            [
                "",
                "Scheduled p99 includes client lag. Admission and handler values "
                "are medians of per-window means, including warmup and metrics traffic.",
                "",
                "| Tier / offered GET/s | Send lag p99 ms | Scheduled p99 ms | "
                "Admission µs | HTTP handler µs |",
                "|---|---:|---:|---:|---:|",
            ]
        )
        for key, cell in summary.items():
            tier, rate = key.split("-")
            fields = ("delay99", "planned99", "admission_us", "handler_us")
            values = [
                " → ".join(f"{cell[k][a]:.3f}" for a in "AB") if k in cell else "—" for k in fields
            ]
            lines.append(
                f"| {tier.upper()} / {rate if rate != '0' else 'max'} | "
                + " | ".join(values)
                + " |"
            )
    (path / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{total:,} replies verified. See {path / 'report.md'}")


def history(directory, output):
    reports = [json.loads(file.read_bytes()) for file in directory.glob("*/summary.json")]
    writer = None
    for report in sorted(reports, key=lambda data: data["run"]["started"]):
        run = report["run"]
        if run["smoke"]:
            continue
        a, b = run["artifacts"]["A"], run["artifacts"]["B"]
        for key, cell in report["scenarios"].items():
            row = dict(
                started=run["started"],
                node=run["node"],
                arch=run["arch"],
                driver=run["runtime"]["driver"],
                scenario=key,
                base=a["name"],
                candidate=b["name"],
                base_sha256=a["sha256"],
                candidate_sha256=b["sha256"],
                control=run["control"],
                blocks=cell["blocks"],
                throttled_blocks=cell["throttled_blocks"],
                paired_p99_pct=cell["p99"]["paired_pct"],
                noise_pct=cell["p99"]["control_abs_pct"],
                paired_get_pct=cell["ops_s"]["paired_pct"],
            )
            for arm, label in (("A", "base"), ("B", "candidate")):
                for field in (
                    "p50",
                    "p95",
                    "p99",
                    "delay99",
                    "planned99",
                    "ops_s",
                    "cpu_us",
                    "anonymous_kib",
                    "rss_kib",
                    "admission_us",
                    "handler_us",
                    "evictions",
                ):
                    unit = "_ms" if field in ("p50", "p95", "p99", "delay99", "planned99") else ""
                    row[f"{label}_{field}{unit}"] = cell.get(field, {}).get(arm, "")
            if writer is None:
                writer = csv.DictWriter(output, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path)
    cli.add_argument("--history", action="store_true", help="Export child runs as CSV")
    args = cli.parse_args()
    if args.history:
        history(args.directory, sys.stdout)
    else:
        write_report(args.directory)
