"""Offline review of the four nextest logs. Never launches a test or touches a host."""

import itertools
import json
from pathlib import Path
import re
import sys


SPEC = json.loads(Path(__file__).with_name("sources.json").read_text())
CASE = SPEC["cold_test"]
PREFIX = "REDDB_EXPERIMENTAL_EXIT_"
CHECKPOINTS = ("DURING_CHECKPOINT_REBUILD", "BEFORE_RETIRED_FREE",
               "AFTER_RETIRED_ENQUEUE", "AFTER_RETIRED_FREE")
RECOVERIES = ("DURING_OWNERSHIP_RECOVERY", "AFTER_OWNERSHIP_SYNC", "AFTER_OWNERSHIP_FINISH")
EXPECTED = list(itertools.product(("false", "true"), CHECKPOINTS, RECOVERIES, range(2, 17, 2)))
SAMPLE = re.compile(
    r"grouped=(true|false) checkpoint=" + PREFIX + r"(\w+) recovery=" + PREFIX +
    r"(\w+) generation=(\d+) Space \{ data: (\d+), wal: (\d+), allocated: (\d+) \}"
)


def inspect(folder):
    log = re.sub(r"\x1b\[[0-9;]*m", "", (folder / "nextest.log").read_text())
    samples = [(mode, check, recovery, int(g), int(data), int(wal), int(space))
               for mode, check, recovery, g, data, wal, space in SAMPLE.findall(log)]
    ordered = [row[:4] for row in samples] == EXPECTED[:len(samples)]
    summaries = re.findall(r"Summary\s+\[[^\]]+\]\s+1 test run: 1 passed\b", log)
    passed = re.findall(r"\bPASS\s+\[\s*([\d.]+)s\].*? " + re.escape(CASE) + r"\s*$", log, re.M)
    success = (
        (folder / "exit").read_text().strip() == "0" and ordered and
        len(samples) == len(EXPECTED) and len(passed) == len(summaries) == 1 and
        not re.search(r"(?m)^\s*(?:FAIL|TIMEOUT|RETRY|TRY \d+ FAIL)\s+\[", log)
    )
    return samples, {"complete": success, "ordered": ordered, "printed": len(samples),
                     "last_printed": samples[-1] if samples else None,
                     "test_seconds": float(passed[0]) if len(passed) == 1 else None}


def main(root):
    report = {}
    rows = {}
    for arm in SPEC["cold_order"]:
        try:
            rows[arm], report[arm] = inspect(root / arm)
        except (OSError, UnicodeError) as error:
            report[arm] = {"complete": False, "error": str(error)}
    differences = {}
    for a, b in (("A1", "B1"), ("A2", "B2")):
        if a in rows and b in rows:
            overlap = list(zip(rows[a], rows[b]))
            first = next((i for i, (x, y) in enumerate(overlap) if x != y), None)
            differences[a + "/" + b] = {
                "compared": len(overlap),
                "first_difference": None if first is None else [first + 1, *overlap[first]],
            }
    print(json.dumps({"runs": report, "sample_comparison": differences}, indent=2))
    if not all(item["complete"] for item in report.values()):
        return 1
    # Size differences need attribution. Matching lengths alone cannot verify content.
    return 2 if any(d["first_difference"] for d in differences.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1])))
