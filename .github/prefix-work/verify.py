"""Verify the two raw, independently built prefix_count_work JSONL files."""
import itertools
import json
import re
import sys
from pathlib import Path

# (formatted source tree, same tree with the reviewed diagnostic applied)
TREES = {
    "tests": ("4127ea291f6983b1041b18c5b050070f684f1fb7", "fafe7344562477c19da5dfc7df18f208578ebda3"),
    "candidate": ("07799e4e0181b8f6f31391b4c756952c7ac5f25f", "778337a93b0e38d4fa12e75340e099fbba7bfce7"),
}
MODES = (False, True, True, False)
N = 100_000
LIMIT = max(64, N // 32)
PATTERNS = {
    "pairs": "user1038%", "ordered": "user1038%", "count": "user1038%", "alias": "user1038%",
    "wide": "user1%", "empty": "zzz%", "mixed": "user1038_@example.com",
}
PROJECTIONS = {"pairs", "ordered"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def same(observed, expected, label):
    # Equality in Python alone would accept True, 1 and 1.0 interchangeably.
    if json.dumps(observed, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f"{label}: received {observed!r}, expected {expected!r}")


def unique_fields(pairs):
    obj = {}
    for key, value in pairs:
        require(key not in obj, f"duplicate JSON property {key!r}")
        obj[key] = value
    return obj


def sql(name):
    fields = "id, email" if name in PROJECTIONS else "COUNT(*) AS n"
    table, column = ("orders AS o", "o.email") if name == "alias" else ("orders", "email")
    order = " ORDER BY id" if name == "ordered" else ""
    return f"SELECT {fields} FROM {table} WHERE {column} LIKE '{PATTERNS[name]}'{order}"


def oracle():
    # Derive the answers from row numbers, without consulting the diagnostic output.
    answers = {}
    for pattern in dict.fromkeys(PATTERNS.values()):
        expr = re.compile("".join({"%": ".*", "_": "."}.get(c, re.escape(c)) for c in pattern))
        bounds = None
        if pattern.endswith("%"):
            low = pattern[:-1]
            bounds = [low, low[:-1] + chr(ord(low[-1]) + 1)]
        rows = []
        candidates = upper = 0
        for number in range(1, N + 1):
            email = f"user{number}@example.com"
            if expr.fullmatch(email):
                rows.append([number, email])
            if bounds and bounds[0] <= email <= bounds[1]:
                candidates += 1
                upper += int(email == bounds[1])
        answers[pattern] = rows, bounds, candidates, upper
    counts = [len(answers[PATTERNS[k]][0]) for k in ("count", "wide", "empty", "mixed")]
    same(counts, [11, 11_112, 0, 10], "generator sanity")
    return answers


def check_provider(work, paged, sorted_index, lookup, candidates, wide, scalar):
    # A declined paged range may be followed by a resident lookup. Neither is a row visit.
    page = lookup and paged
    resident = lookup and sorted_index and (not page or wide)
    providers = []
    if page:
        providers.append(["paged", "orders", "email"])
    if resident:
        providers.append(["sorted", "orders", "email"])
    same(work["providers"], providers, "actual providers")
    same(work["paged_results"], [None if wide else candidates] if page else [], "paged reply")
    same(work["sorted_results"], [candidates] if resident else [], "sorted reply")
    same(work["paged_broad"], int(page and wide), "provider rejection")
    same(work["paged_postings"] + work["paged_overlay"],
         min(candidates, LIMIT + 1) if page else 0, "paged range entries examined")
    same(work["paged_verified"], candidates if page and not wide else 0, "provider row checks")
    # collect_candidates_from_sample counts a cloned iterator for memory admission,
    # then walks the original iterator to copy each ID into the result.
    same(work["sorted_postings"], 2 * candidates if resident else 0, "sorted posting visits")
    delivered = resident or (page and not wide)
    limits = [[candidates, LIMIT]] if scalar and delivered else []
    same(work["aggregate_limits"], limits, "IDs and limit at aggregate admission")


def check_work(work, side, position, name, availability, expected):
    rows, bounds, candidates, upper = expected
    numbers = """helpers blocked fence_changes paged_postings paged_overlay paged_verified
                 paged_broad sorted_postings projection_runs aggregate_scans aggregate_reads
                 retries provider_retries indexed_visits indexed_visible aggregate_visible
                 indexed_like indexed_matches scan_like scan_matches upper_examined
                 upper_matched fallback started finished""".split()
    arrays = ["bounds", "providers", "paged_results", "sorted_results", "aggregate_limits"]
    require(set(work) == set(numbers + arrays + ["forced"]), "work fields differ")
    for key in numbers:
        require(type(work[key]) is int and work[key] >= 0, f"invalid work counter {key}")
    forced = MODES[position]
    scalar = name not in PROJECTIONS
    helper = not scalar or side == "candidate"
    # ORDER BY can use a different access path. It must still prove its actual work.
    if name == "ordered" and work["helpers"] == 0:
        helper = False
    lookup = helper and not forced and bounds is not None
    wide = candidates > LIMIT
    indexed = lookup and not wide
    exposed = candidates if indexed else 0
    scanned = 0 if indexed else N
    counters = {
        "forced": forced, "helpers": int(helper), "blocked": int(helper and forced),
        "bounds": [bounds] if lookup else [],
        "retries": 0, "provider_retries": 0, "fence_changes": 0, "fallback": 0,
        "projection_runs": int(not scalar),
        "aggregate_scans": int(scalar and not indexed),
        "aggregate_reads": int(scalar and indexed),
        "indexed_visits": exposed, "indexed_visible": exposed,
        "aggregate_visible": exposed if scalar else 0,
        "indexed_like": exposed, "indexed_matches": len(rows) if indexed else 0,
        "upper_examined": upper if indexed else 0, "upper_matched": 0,
        "scan_like": scanned, "scan_matches": 0 if indexed else len(rows),
        "started": exposed + scanned, "finished": exposed + scanned,
    }
    for key, value in counters.items():
        same(work[key], value, key)
    check_provider(work, *availability, lookup, candidates, wide, scalar)
    return int(scalar and indexed)


def verify(paths):
    expected = oracle()
    slots = list(itertools.product(range(4), PATTERNS))
    required = {(side, pos, name) for side in TREES for pos, name in slots}
    seen, repeats, errors = set(), {}, []
    availability = None
    total = 0
    for side, path in zip(TREES, paths, strict=True):
        lines = path.read_text(encoding="utf-8").splitlines()
        total += len(lines)
        if len(lines) != len(slots):
            errors.append(f"{side}: expected 28 raw observations, received {len(lines)}")
        for line_no, line in enumerate(lines, 1):
            context = f"{side} line {line_no}"
            try:
                entry = json.loads(line, object_pairs_hook=unique_fields)
                require(set(entry) == {"source", "tree", "paged", "sorted", "position", "name",
                                       "sql", "observation"}, "raw fields differ")
                same([entry["source"], entry["tree"]], list(TREES[side]), "source and tree")
                position, name = entry["position"], entry["name"]
                require(type(position) is int and type(name) is str, "incorrect key types")
                key = side, position, name
                require(key in required and key not in seen, f"unknown or duplicate slot {key}")
                seen.add(key)
                context = str(key)
                same([position, name], list(slots[line_no - 1]), "statement order")
                same(entry["sql"], sql(name), "statement text")
                flags = entry["paged"], entry["sorted"]
                require(all(type(f) is bool for f in flags) and any(flags), "email index absent")
                if availability is None:
                    availability = flags
                same(flags, availability, "same provider availability across both trees")
                obs = entry["observation"]
                require(set(obs) == {"work", "cache_hits", "completed", "result"}, "observation fields")
                same(obs["cache_hits"], 0, "result cache hits")
                answer = expected[PATTERNS[name]]
                want_rows = answer[0]
                result = obs["result"]
                if name == "pairs":
                    # Keep duplicate rows. Sort a copy of only the unordered query.
                    result = dict(result, rows=sorted(result["rows"], key=lambda row: row[0]))
                if name in PROJECTIONS:
                    same(result, {"columns": ["id", "email"], "rows": want_rows}, "typed pairs")
                else:
                    same(result, {"columns": ["n"], "rows": [[len(want_rows)]]}, "typed count")
                complete = check_work(obs["work"], side, position, name, availability, answer)
                same(obs["completed"], complete, "completed indexed aggregates")
                canonical = dict(obs, result=result)
                mode = side, MODES[position], name
                same(canonical, repeats.setdefault(mode, canonical), "reversed mode order")
                print("PASS", *key, "indexed LIKE", obs["work"]["indexed_like"],
                      "scan LIKE", obs["work"]["scan_like"], "completed", complete)
            except (ValueError, KeyError, IndexError, TypeError) as exc:
                errors.append(f"{context}: {exc}")
    if total != 56 or seen != required or len(repeats) != 28:
        errors.append(f"expected 56 unique observations, raw={total}, unique={len(seen)}, "
                      f"missing={sorted(required - seen)}")
    if errors:
        raise SystemExit("\n".join(errors))
    print("PASS 56 unique observations, both trees and both mode orders")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: verify.py TESTS.jsonl CANDIDATE.jsonl")
    verify([Path(arg) for arg in sys.argv[1:]])
