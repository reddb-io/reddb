"""Ordered pages on main and on the change, alternating on one machine. "C" is the program of "A" again: the noise."""
import json, os, shutil, statistics, subprocess, tempfile
from pathlib import Path

temp = Path(os.environ["RUNNER_TEMP"])
out = temp / "evidence"
out.mkdir()
fixture = (temp / "pages_speed.rs").read_bytes()
change = "e8466513ae0e444d2273ef5903817a45bfdd566c"
# "B" gives up after one row in 384 without matches, "D" after one in 512.
commits = {"A": "100950883e86bb2a2f796e6d7bf076c1d95ee062", "B": change, "D": change}
limits = {"B": 384, "D": 512}
source = Path("crates/reddb-server/src/runtime/paged_btree_ordered_end.rs")
path = Path("crates/reddb-server/tests/pages_speed.rs")
for arm, sha in commits.items():
    subprocess.run(["git", "checkout", "-q", "--detach", sha], check=True)
    path.write_bytes(fixture)
    if arm in limits:
        text = source.read_text()
        old = "const ROWS_PER_LOOKUP_WITHOUT_MATCH: usize = 256;"
        assert text.count(old) == 1
        source.write_text(text.replace(old, old.replace("256", str(limits[arm]))))
    log = subprocess.run(["cargo", "test", "--locked", "--release", "-p", "reddb-io-server", "--test", "pages_speed", "--no-run", "--message-format=json-render-diagnostics"],
                         check=True, stdout=subprocess.PIPE, text=True).stdout
    path.unlink()
    subprocess.run(["git", "checkout", "-q", "--", "crates"], check=True)
    exe = [m["executable"] for m in map(json.loads, log.splitlines()) if m.get("reason") == "compiler-artifact" and m["target"]["name"] == "pages_speed" and m.get("executable")]
    shutil.copy2(exe[-1], temp / arm)
shutil.copy2(temp / "A", temp / "C")

rounds, answers = [], {}
for i in range(10):
    row = {}
    for arm in ("ABDC", "CDBA", "BCAD", "DACB", "ADCB")[i % 5]:
        with tempfile.TemporaryDirectory(dir=temp) as folder:
            p = subprocess.run([temp / arm, "matched_release_pages", "--exact", "--nocapture", "--test-threads=1"], cwd="crates/reddb-server",
                               env=dict(os.environ, TMPDIR=folder), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1200)
        if p.returncode or "1 passed;" not in p.stdout:
            print(p.stdout[-4000:])
            raise SystemExit(f"round {i} {arm} failed")
        found = [json.loads(line.split("MEASURE ", 1)[1]) for line in p.stdout.splitlines() if "MEASURE " in line]
        for m in found:
            if answers.setdefault(m["label"], m["rows"]) != m["rows"]:
                raise SystemExit(f"WRONG ANSWER round {i} {arm} {m['label']}: {m['rows']} and {answers[m['label']]}")
        row[arm] = {m["label"]: statistics.median(m["ns"]) / 1e6 for m in found}
    rounds.append(row)
    (out / "rounds.json").write_text(json.dumps(dict(commits=commits, rounds=rounds), indent=1))
    print("round", i, {k: round(v["warm_rare"], 2) for k, v in row.items()}, flush=True)

middle = statistics.median
print(f"{'median ms over 10 rounds':28}{'main':>10}" + "".join(f"{name:>10}{'/main':>8}{'range':>14}" for name in ("1 in 384", "1 in 512", "noise")))
for label in rounds[0]["A"]:
    if not label.startswith(("warm_", "first_")):
        continue
    span = lambda x: f"{min(x):.3f}-{max(x):.3f}"
    line = f"{label:28}{middle(r['A'][label] for r in rounds):10.3f}"
    for arm in "BDC":
        ratio = [r[arm][label] / r["A"][label] for r in rounds]
        line += f"{middle(r[arm][label] for r in rounds):10.3f}{middle(ratio):8.3f}{span(ratio):>14}"
    print(line)
print("All answers of main and the change are the same in every round.")
