"""Measure RedDB against a versioned corpus of PostgreSQL SQL forms."""

import argparse
import json
from pathlib import Path

from client_matrix import IMAGES, database, sql_observation
from vocabulary_cases import SQL_FORMS


def observe(image, executable=None):
    with database(image, executable) as server:
        return {
            name: sql_observation(server, sql)
            for _, name, sql in SQL_FORMS
        }


def compare(reference, executable):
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
        elif actual["status"] in {"timeout", "client_error"}:
            outcome = "test_error"
        elif actual["status"] == "ok":
            outcome = "different_result"
        else:
            outcome = "rejected"
        results.append({
            "family": family, "form": name, "result": outcome,
            "postgresql": expected, "reddb": actual,
        })
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", type=Path, required=True, help="Linux red executable")
    parser.add_argument("--postgres", choices=IMAGES, default="17.12")
    parser.add_argument("--json", type=Path, help="write the full comparison")
    parser.add_argument("--require-all", action="store_true", help="fail unless every SQL form matches")
    args = parser.parse_args()

    try:
        results = compare(args.postgres, args.red.resolve(strict=True))
    except (OSError, RuntimeError) as error:
        parser.exit(2, f"Could not run SQL vocabulary comparison: {error}\n")

    valid = sum(result["result"] not in {"invalid_control", "test_error"} for result in results)
    matched = sum(result["result"] == "match" for result in results)
    for result in results:
        print(f'{result["result"]:16} {result["family"]:14} {result["form"]}')
    print(f"PostgreSQL {args.postgres} vocabulary corpus: {matched}/{valid} measured forms matched")
    if args.json:
        report = {"postgresql": args.postgres, "matched": matched, "measured": valid, "cases": results}
        args.json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if valid != len(results):
        return 2
    return 1 if args.require_all and matched != valid else 0


if __name__ == "__main__":
    raise SystemExit(main())
