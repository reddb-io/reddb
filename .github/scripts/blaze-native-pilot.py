"""Compare native library-test runs on two clean checkouts of the same RedDB commit."""
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import time

ROOT = Path(os.environ["RUNNER_TEMP"])
OUT = ROOT / "pilot-results"
OUT.mkdir(exist_ok=True)
TREES = {name: ROOT / f"pilot-{name}" for name in ("cargo", "blaze")}
MODULE = Path("crates/reddb-types/src/catalog.rs")
ORIGINAL = (TREES["cargo"] / MODULE).read_text()
EXPECTED = "catalog::tests::subscription_operations_round_trip_canonical_names"
CASES = re.compile(r"^test ([^\s]+) \.\.\. (ok|FAILED)\s*$", re.M)
results = []


def edit(before, after, source=ORIGINAL):
    if source.count(before) != 1:
        raise RuntimeError(f"Expected exactly one occurrence of {before!r}")
    return source.replace(before, after)


def run(tool, stage, source, alias="", limit=480):
    tree = TREES[tool]
    path = tree / MODULE
    if path.read_text() != source:
        path.write_text(source)
    cmd = [tool, "test"]
    if tool == "cargo":
        cmd.append("--locked")
    cmd.extend(["-p", "reddb-io-types", "--lib"])
    if tool == "blaze":
        cmd.extend(["--", "--run-all", "--format", "json"])
    logfile = OUT / f"{tool}-{stage}.log"
    env = dict(os.environ, REDDB_PILOT_ALIAS=alias, BLAZE_TESTS="all")
    print(f"Starting {tool} {stage}", flush=True)
    start = time.perf_counter()
    with logfile.open("w") as log:
        process = subprocess.run(["timeout", "-k", "10", str(limit), *cmd], cwd=tree,
                                 env=env, stdout=log, stderr=subprocess.STDOUT)
    seconds = time.perf_counter() - start
    log = logfile.read_text(errors="replace")
    cases = CASES.findall(log)
    if tool == "blaze":
        for line in log.splitlines():
            if not line.startswith('{"event":'):
                continue
            event = json.loads(line)
            if event.get("event") == "test" and event["outcome"] in ("passed", "failed"):
                status = "ok" if event["outcome"] == "passed" else "FAILED"
                cases.append((event["path"], status))
    passed = {name for name, status in cases if status == "ok"}
    failed = {name for name, status in cases if status == "FAILED"}
    names = passed | failed
    row = dict(tool=tool, stage=stage, seconds=round(seconds, 4), exit=process.returncode,
               passed=len(passed), failed=sorted(failed))
    results.append(row)
    (OUT / "observations.json").write_text(json.dumps(results, indent=2))
    print(f"{row}\n{log[-750:]}", flush=True)
    return row, names, log


def green(row, names, expected):
    return row["exit"] == 0 and row["passed"] == 350 and not row["failed"] and names == expected


baseline = {t: run(t, "baseline", ORIGINAL, limit=2400 if t == "blaze" else 480) for t in TREES}
reference = baseline["cargo"][1]
eligible = []
for tool in TREES:
    row, names, _ = baseline[tool]
    ok = green(row, names, reference)
    broken = edit('Self::Insert => "INSERT",', 'Self::Insert => "INSERT_PROBE",')
    row, names, log = run(tool, "negative", broken, limit=300 if ok else 120)
    detected = (row["exit"] not in (0, 124, 137) and row["failed"] == [EXPECTED]
                and row["passed"] == 349 and names == reference and "INSERT_PROBE" in log)
    if ok and detected:
        restored, names, _ = run(tool, "restored", ORIGINAL)
        if green(restored, names, reference):
            eligible.append(tool)

# Observe each new alias at runtime in an existing test. Every timed edit then
# changes only the match arm in from_str, keeping the test count and names fixed.
warm_source = edit('assert_eq!(SubscriptionOperation::from_str("UPSERT"), None);',
                   'let alias = std::env::var("REDDB_PILOT_ALIAS").unwrap();\n'
                   '        assert_eq!(SubscriptionOperation::from_str(&alias), '
                   'Some(SubscriptionOperation::Insert));\n'
                   '        assert_eq!(SubscriptionOperation::from_str("UPSERT"), None);')
arm = '"INSERT" => Some(Self::Insert),'


def alias_source(alias):
    return edit(arm, f'"INSERT" | "{alias}" => Some(Self::Insert),', warm_source)


for tool in eligible.copy():
    row, names, _ = run(tool, "warm", alias_source("PILOT_WARM"), "PILOT_WARM")
    if not green(row, names, reference):
        eligible.remove(tool)
for i in range(1, 6):
    alias = f"PILOT_X64_{i}"
    order = eligible.copy() if i % 2 else eligible[::-1]
    for tool in order:
        row, names, _ = run(tool, f"edit-{i}", alias_source(alias), alias)
        if not green(row, names, reference):
            eligible.remove(tool)

with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
    summary.write("## Company x64 results\n\n| Tool | Stage | Exit | Passed | Failed | Seconds |\n")
    summary.write("|---|---|---:|---:|---:|---:|\n")
    for r in results:
        summary.write(f'| {r["tool"]} | {r["stage"]} | {r["exit"]} | {r["passed"]} | '
                      f'{len(r["failed"])} | {r["seconds"]:.3f} |\n')
    for tool in eligible:
        times = [r["seconds"] for r in results if r["tool"] == tool and r["stage"].startswith("edit-")]
        summary.write(f"\n{tool} median after one function edit = {median(times):.3f} s\n")
raise SystemExit(0 if len(eligible) == 2 else 1)
