#!/usr/bin/env python3
"""Compare the pinned NetBird Management workload through the PostgreSQL protocol."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
import tempfile

from netbird_management import MANAGEMENT, POSTGRES, qualify


def query_templates(path):
    statements = Counter()
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        if sql := event.get("query"):
            # Keep protocol placeholders, but collapse synthetic fixture literals.
            sql = re.sub(r"'(?:''|[^'])*'", "'?'", sql)
            statements[" ".join(sql.split())] += 1
    return dict(sorted(statements.items()))


def observe(red, workload, trace):
    runs, errors = qualify(red, exercise=workload, query_log=trace)
    templates = query_templates(trace)
    if len(runs) != 2 or not templates:
        raise RuntimeError("expected two Management lifecycles and a non-empty PGWire trace")
    return {"runs": [json.loads(result) for result in runs], "query_templates": templates,
            "database_errors": errors}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", type=Path, required=True, help="Linux red executable")
    parser.add_argument("--report", type=Path, help="write API results and SQL inventory as JSON")
    args = parser.parse_args()
    workload = Path(__file__).with_name("netbird_workload.py").read_text(encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="reddb-netbird-parity-") as tmp:
        print("Running NetBird with PostgreSQL", flush=True)
        control = observe(None, workload, Path(tmp) / "postgres.jsonl")
        print("Running NetBird with RedDB", flush=True)
        red = observe(args.red, workload, Path(tmp) / "reddb.jsonl")
    differences = []
    totals = Counter()
    for phase, control_cases, red_cases in zip(("startup", "restart"), control["runs"], red["runs"]):
        for case in sorted(set(control_cases) | set(red_cases)):
            expected = control_cases.get(case)
            actual = red_cases.get(case)
            totals["cases"] += 1
            if expected and expected["ok"] and actual and actual["ok"] and expected["status"] == actual["status"]:
                totals["matches"] += 1
            else:
                if not expected or not expected["ok"]:
                    reason = "invalid control"
                elif actual is None:
                    reason = "prerequisite failed"
                else:
                    reason = "different outcome"
                totals[reason] += 1
                differences.append({"phase": phase, "case": case, "reason": reason,
                                    "postgres": expected, "reddb": actual})
                print(f"{phase} / {case}: PostgreSQL {expected}, RedDB {actual}")
    common = set(control["query_templates"]) & set(red["query_templates"])
    print(f"{totals['matches']}/{totals['cases']} API checks matched across startup and restart")
    print(f"SQL templates: {len(control['query_templates'])} PostgreSQL, {len(red['query_templates'])} RedDB, {len(common)} common")
    if args.report:
        report = {"netbird_image": MANAGEMENT, "postgres_image": POSTGRES, "totals": totals,
                  "common_templates": sorted(common), "differences": differences,
                  "postgres": control, "reddb": red}
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return int(bool(differences))


if __name__ == "__main__":
    raise SystemExit(main())
