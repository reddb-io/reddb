"""Compare bench-rql.mjs reports without mixing machines, targets or browser versions."""
import argparse
import csv
import json
import math
from pathlib import Path

COUNTERS = ("allocs", "reallocs", "requested_bytes")


def index(report):
    result = {}
    fields = COUNTERS if report["check"] else (*COUNTERS, "median_ns")
    for suite in report["results"]:
        if len(suite["rows"]) != 60:
            raise ValueError("Incomplete RQL suite")
        for row in suite["rows"]:
            key = (
                suite["target"],
                suite.get("browser", ""),
                suite.get("version", ""),
                row["case"],
                row["stage"],
                row["bytes"],
            )
            if key in result:
                raise ValueError(f"Duplicate measurement {key}")
            if any(type(row[k]) is not int or row[k] < 0 for k in COUNTERS):
                raise ValueError(f"Invalid allocation count for {key}")
            if not report["check"] and not (0 < row["median_ns"] < math.inf):
                raise ValueError(f"Invalid timing for {key}")
            result[key] = {k: row[k] for k in fields}
    if not result:
        raise ValueError("No RQL results")
    return result


def compare(a, b, control=None):
    if control is not None and control["revision"] != a["revision"]:
        raise ValueError("The control must repeat the baseline revision")
    for field in ("rustc", "node", "platform", "cpu", "check"):
        if b[field] != a[field] or (control and control[field] != a[field]):
            raise ValueError(f"Mismatched {field}")
    left, right = index(a), index(b)
    repeat = index(control) if control is not None else None
    if left.keys() != right.keys() or (repeat and left.keys() != repeat.keys()):
        raise ValueError("Different targets, browser versions or inputs")
    for key, metrics in left.items():
        for field, value in metrics.items():
            yield (
                *key,
                field,
                value,
                right[key][field],
                right[key][field] - value,
                repeat[key][field] - value if repeat else "",
            )


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("base", type=Path)
    cli.add_argument("candidate", type=Path)
    cli.add_argument("--control", type=Path)
    cli.add_argument("--out", required=True, type=Path)
    args = cli.parse_args()
    reports = {
        name: json.loads(path.read_bytes())
        for name, path in (
            ("base", args.base),
            ("candidate", args.candidate),
            ("control", args.control),
        )
        if path is not None
    }
    rows = list(compare(reports["base"], reports["candidate"], reports.get("control")))
    args.out.mkdir(parents=True, exist_ok=False)
    for name, report in reports.items():
        (args.out / f"{name}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    with (args.out / "comparison.csv").open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(
            [
                "target",
                "browser",
                "version",
                "case",
                "stage",
                "bytes",
                "metric",
                "base",
                "candidate",
                "delta",
                "control_minus_base",
            ]
        )
        writer.writerows(rows)


if __name__ == "__main__":
    main()
