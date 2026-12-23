"""history.py OLD NEW   Does the history of a checkpoint name every collection that changed? After a restart, a kill, a restore, on a replica, with a folder of OLD, and OLD again afterwards. Loopback, made-up data."""
import os, sys; sys.argv += ["-", "-", "-"]; ARGS = sys.argv[1:3]; sys.argv[1:4] = ["single", "0", "-"]
import proof; from proof import *
OLD, NEW = map(os.path.abspath, ARGS); name = lambda r: "old" if r == OLD else "new"
def last(port):
    """Collection -> (kind, number) of the newest checkpoint; and the numbers of all collections."""
    s, t = http(port, "/manifest"); assert s == 200, t[:300]; ev = json.loads(t); ev = ev if isinstance(ev, list) else ev.get("events") or ev.get("manifest_events") or ev.get("manifest"); [e.update(snapshot_min=int(e["snapshot_min"])) for e in ev]; top = max(e["snapshot_min"] for e in ev)
    s, r = http(port, "/roots"); assert s == 200, r[:300]; r = json.loads(r); r = r.get("roots", r.get("collection_roots", r)); return top, {e["collection"]: e["kind"] for e in ev if e["snapshot_min"] == top}, r
def mark(port, what, changed, quiet=()):
    s, t = http(port, "/checkpoint", {}); check(f"{what}: checkpoint", s == 200, t[:200]); top, ev, roots = last(port)
    for c in changed: check(f"{what}: {c} is named as changed", ev.get(c) in ("update", "insert"), f"checkpoint {top}: {ev}")
    for c in quiet: print("INFO", what, c, "did not change and is", "named as " + ev[c] if c in ev else "not named", flush=True)
    return roots
shutil.rmtree(proof.W, True); os.makedirs(proof.W); n = 0
def change(port): global n; n += 1; must(port, f"UPDATE a SET v = {n} WHERE id = 1")
p = start(OLD, "h", P); [must(P, f"CREATE TABLE {t} (id INT, v INT)") for t in "ab"]; [must(P, f"INSERT INTO {t} (id, v) VALUES " + ",".join(f"({i},0)" for i in range(2000))) for t in "ab"]
mark(P, "old, first", ["a", "b"]); change(P); r = mark(P, "old, second", ["a"], ["b"]); print("INFO the value of a in the old version:", r["a"], type(r["a"]).__name__); stop_clean(p)
for step, red in enumerate([NEW, NEW, NEW, OLD, NEW, OLD]):
    what = f"step {step}, {name(red)} program"; p = start(red, "h", P)
    change(P); r = mark(P, what + ", first change after a clean start", ["a"], ["b"]); mark(P, what + ", nothing changed", [], ["a", "b"]); change(P); mark(P, what + ", next change", ["a"], ["b"])
    must(P, "DELETE FROM b WHERE id = " + str(step)); mark(P, what + ", one row deleted", ["b"], ["a"]); must(P, f"INSERT INTO b (id, v) VALUES ({step}, 0)"); mark(P, what + ", the row is back", ["b"], ["a"])
    change(P); time.sleep(1.5); p.kill(); p.wait(); p = start(red, "h", P); mark(P, what + ", changed, then a kill before the checkpoint", ["a"], ["b"]); check(what + ": the value", must(P, "SELECT v FROM a WHERE id = 1")[0]["v"] == n)
    if red == NEW and step == 0: print("INFO the value of a in the new version:", r["a"], type(r["a"]).__name__)
    s, t = http(P, "/health"); check(what + ": healthy", s == 200, t[:300]); stop_clean(p)
dump = proof.W + "/a.jsonl"; q = subprocess.run([NEW, "dump", "--path", proof.W + "/h/a.rdb", "-o", dump], env=ENV, capture_output=True, text=True); check("dump", q.returncode == 0, q.stderr[-300:])
os.makedirs(proof.W + "/r"); q = subprocess.run([NEW, "restore", "--path", proof.W + "/r/a.rdb", "-i", dump], env=ENV, capture_output=True, text=True); check("restore", q.returncode == 0, q.stderr[-300:])
p = start(NEW, "r", P); change(P); mark(P, "restored, first change", ["a"], ["b"]); change(P); mark(P, "restored, next change", ["a"], ["b"]); stop_clean(p)
x = start(NEW, "p", P, "--role", "primary"); [must(P, f"CREATE TABLE {t} (id INT, v INT)") for t in "ab"]; [must(P, f"INSERT INTO {t} (id, v) VALUES " + ",".join(f"({i},0)" for i in range(2000))) for t in "ab"]; y = start(NEW, "s", P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
def follows():
    for _ in range(600):
        s, t = http(P + 10, "/query", {"query": "SELECT v FROM a WHERE id = 1"})
        if s == 200 and [z["values"]["v"] for z in json.loads(t)["result"]["records"]] == [n]: return True
        time.sleep(.2)
    return False
for turn in range(3):
    change(P); check(f"replica, turn {turn}: it follows", follows()); s, t = http(P + 10, "/checkpoint", {})
    if s != 200: print("INFO the replica takes no checkpoint on request:", s, t[:150]); stop_clean(y); y = start(NEW, "s", P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
    top, ev, _ = last(P + 10); check(f"replica, turn {turn}: a is named as changed", ev.get("a") in ("update", "insert"), f"{top}: {ev}")
stop_clean(y); stop_clean(x); print("FAILURES", proof.bad); sys.exit(proof.bad > 0)
