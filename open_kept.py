"""open_kept.py FOLDER TURNS NAME=path...   Open copies of a kept folder with every program and compare all rows with those the last program finds.
After the first comparison: a save, a kill, one more start, and the same comparison again."""
import collections, os, pathlib, re, shutil, sys, time
FOLDER, TURNS = sys.argv[1], int(sys.argv[2]); NAMES = sys.argv[3:]
text_of = pathlib.Path("kill_inside.py").read_text(encoding="utf-8").split("KEPT, RESULTS")[0]
sys.argv = ["kill_inside.py", "1"] + NAMES
exec(compile(text_of, "kill_inside.py", "exec"))
def rows(w):
    """Count, sum and number of rows per thousand keys, over the key and over the index."""
    found = [one(w, "SELECT COUNT(*) AS total FROM t"), one(w, "SELECT SUM(n) AS total FROM t"), one(w, "SELECT COUNT(*) AS total FROM t WHERE n >= 0")]
    for b in range(ROWS // 1000):
        where = f"WHERE id >= {b * 1000} AND id < {b * 1000 + 1000}"
        found.append((one(w, f"SELECT SUM(n) AS total FROM t {where}"), one(w, f"SELECT COUNT(*) AS total FROM t {where}")))
    return found
def attempt(name, red):
    X = f"{FOLDER}-{name}"; shutil.rmtree(X, True); shutil.copytree(FOLDER, X); at = os.path.getsize(X + "/log"); begun = time.time(); p, w = start(red, X)
    if not w:
        why = [l for l in text(X, at).splitlines() if "failed" in l or "error" in l][-1:]; shutil.rmtree(X, True); return None, f"NO START ({p}) {why}"
    took = time.time() - begun; first = rows(w); save(); p.kill(); p.wait(); p, w = start(red, X); again = rows(w) if w else None
    if w: p.kill(); p.wait()
    shutil.rmtree(X, True); return (first, again), f"starts in {took:.1f}s"
programs = [a.split("=", 1) for a in NAMES]; judge = programs[-1]
right, how = attempt(*judge); print("JUDGE", judge[0], how, right and right[0][:3], "the same after a save, a kill and a start:", bool(right) and right[0] == right[1], flush=True)
assert right and right[0] == right[1] and right[0][0] == ROWS and right[0][2] == ROWS
tally = collections.defaultdict(collections.Counter)
for turn_number in range(TURNS):
    for name, red in programs:
        found, how = attempt(name, red)
        result = "no start" if found is None else "all rows the same" if found == right else "OTHER ROWS"
        tally[name][result] += 1; print("KEPTFOLDER", turn_number + 1, name, how, result, "" if result != "OTHER ROWS" else [i for i, (a, b) in enumerate(zip(found[0], right[0])) if a != b][:8], flush=True)
print("KEPT", {k: dict(v) for k, v in tally.items()}, flush=True)
