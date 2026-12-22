#!/usr/bin/env python3
"""Tell a test run that failed from one where the tests did not run.

Usage: test_suite_report.py RESULTS_DIR SHARD...

Each shard uploads its nextest report as RESULTS_DIR/test-results-SHARD/junit.xml.
nextest writes that file only when it finishes, so a shard that did not compile,
crashed or ran out of time has none.
"""
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


def read(results, shard):
    """Return (tests, failed), or None when the shard has no result."""
    try:
        suites = ET.parse(results / f"test-results-{shard}" / "junit.xml").getroot()
        tests = int(suites.get("tests", 0))
        failed = int(suites.get("failures", 0)) + int(suites.get("errors", 0))
    except (OSError, ET.ParseError, ValueError):
        return None
    return (tests, failed) if tests else None


def main(argv):
    results, shards = Path(argv[1]), argv[2:]
    if not shards:
        raise SystemExit("expected at least one shard")
    found = {shard: read(results, shard) for shard in shards}
    missing = [shard for shard, result in found.items() if result is None]

    lines = ["| Shard | Tests | Failed |", "|---|---|---|"]
    for shard, result in found.items():
        lines.append(f"| {shard} | {result[0]} | {result[1]} |" if result
                     else f"| {shard} | **did not run** | - |")
    print("\n".join(lines))
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write("\n".join(["## Test Suite", "", *lines, ""]))
    if missing:
        print(f"::error title=Tests did not run::No results from: {', '.join(missing)}. "
              "They did not compile, crashed or ran out of time.")
        raise SystemExit(1)


if __name__ == "__main__":
    main(sys.argv)
