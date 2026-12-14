"""Measure RedDB against a versioned corpus of PostgreSQL SQL forms."""

import argparse
import json
from pathlib import Path

from client_matrix import IMAGES, database, sql_observation
from vocabulary_cases import KNOWN_GAPS, SQL_FORMS


def observe(image, executable=None):
    with database(image, executable) as server:
        return {
            name: sql_observation(server, sql)
            for _, name, sql in SQL_FORMS
        }


def compare(reference, executable):
    form_names = {name for _, name, _ in SQL_FORMS}
    if len(form_names) != len(SQL_FORMS) or not KNOWN_GAPS <= form_names:
        raise RuntimeError("SQL form names must be unique and include every known gap")
    image = IMAGES[reference]
    control = observe(image)
    candidate = observe(image, executable)
    results = []
    for family, name, _ in SQL_FORMS:
        expected, actual = control[name], candidate[name]
        if expected["status"] != "ok":
            outcome = "invalid_control"
        elif actual["status"] == "ok" and actual["output"] == expected["output"]:
            outcome = "match"
        elif actual["status"] == "protocol_error":
            outcome = "protocol_error"
        elif actual["status"] in {"timeout", "client_error"}:
            outcome = "test_error"
        elif actual["status"] == "ok":
            outcome = "different_result"
        else:
            outcome = "rejected"
        results.append({
            "family": family, "form": name, "result": outcome,
            "required": name not in KNOWN_GAPS,
            "postgresql": expected, "reddb": actual,
        })
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", type=Path, required=True, help="Linux red executable")
    parser.add_argument("--postgres", choices=IMAGES, default="17.12")
    parser.add_argument("--json", type=Path, help="write the full comparison")
    gate = parser.add_mutually_exclusive_group()
    gate.add_argument("--require-all", action="store_true", help="fail unless every SQL form matches")
    gate.add_argument("--require-baseline", action="store_true", help="fail on any regression outside the known gaps")
    args = parser.parse_args()

    try:
        results = compare(args.postgres, args.red.resolve(strict=True))
    except (OSError, RuntimeError) as error:
        parser.exit(2, f"Could not run SQL vocabulary comparison: {error}\n")

    valid = sum(result["result"] not in {"invalid_control", "test_error"} for result in results)
    matched = sum(result["result"] == "match" for result in results)
    required = [result for result in results if result["required"]]
    required_matched = sum(result["result"] == "match" for result in required)
    for result in results:
        print(f'{result["result"]:16} {result["family"]:14} {result["form"]}')
    print(
        f"PostgreSQL {args.postgres} vocabulary corpus: {matched}/{valid} measured forms matched. "
        f"Baseline: {required_matched}/{len(required)} required forms matched."
    )
    if args.json:
        report = {
            "postgresql": args.postgres,
            "matched": matched,
            "measured": valid,
            "required": len(required),
            "required_matched": required_matched,
            "cases": results,
        }
        args.json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if valid != len(results):
        return 2
    if args.require_all and matched != valid:
        return 1
    return int(args.require_baseline and required_matched != len(required))


if __name__ == "__main__":
    raise SystemExit(main())
