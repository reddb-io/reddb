"""sums.py SECONDS TURNS CASES NAME=PROGRAM...   Is every confirmed update there before and after a kill? Loopback, made-up data.
CASES: comma list of none, rollback, open (an insert into a graph that ends that way before the load).
4 writers, one table each, one UPDATE of one row at a time (n = n + 1), a manual checkpoint every 2 s. All writers have stopped before the kill, so no statement
is in flight: every value must be exact. Durability: the server's default. For a wrong turn: rows, expected and found value, before and after the kill, scan and
index, and the folder as it was right after the kill is kept in ./wrong/."""
import sys, collections; from pathlib import Path
seconds, turns, cases, programs = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3].split(","), [a.split("=", 1) for a in sys.argv[4:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split('if sys.argv[1] == "speed"')[0])
P = 16400; W = os.path.abspath("wsums"); ROWS = 20_000
MODE = os.environ.get("MODE", "")  # strict or async, else the default
if MODE: ENV |= {"REDDB_DURABILITY": MODE, "REDDB_DURABILITY_MODE": MODE}
def table(k): return {r["id"]: r["n"] for r in must(P, f"SELECT id, n FROM t{k}")}
def differs(want, got):
    bad = {i: (want.get(i, 0), got.get(i)) for i in range(1, ROWS + 1) if got.get(i) != want.get(i, 0)}
    if len(got) != ROWS or bad: return dict(rows=len(got), wrong=len(bad), missing_updates=sum(w - (g or 0) for w, g in bad.values() if (g or 0) < w), extra_updates=sum(g - w for w, g in bad.values() if g is not None and g > w), first={i: bad[i] for i in list(bad)[:8]})
wrong = 0
for turn in range(turns):
    order = programs if turn % 2 == 0 else programs[::-1]
    for name, red in order:
        for case in cases:
            shutil.rmtree(W, True); p = start(red, "a", P); c = Wire(P + 2)
            if turn == 0: print("MODE", name, http(P, "/query", {"query": "SHOW CONFIG durability.mode"})[1][-200:], flush=True)
            for t in range(4):
                c.query(f"CREATE TABLE t{t} (id INT PRIMARY KEY, n INT, txt TEXT)")
                for s in range(0, ROWS, 500): c.query(f"INSERT INTO t{t} (id, n, txt) VALUES " + ",".join(f"({i + 1}, 0, 'some text of row {i}')" for i in range(s, s + 500)))
            c.query("CREATE GRAPH g"); c.query("INSERT INTO g NODE (label, node_type) VALUES ('a', 'S')"); http(P, "/checkpoint", {}); http(P, "/checkpoint", {})
            other = Wire(P + 2)
            if case != "none": other.query("BEGIN"); other.query("INSERT INTO g NODE (label, node_type) VALUES ('b', 'S')")
            if case == "rollback": other.query("ROLLBACK")
            stop = time.time() + seconds; want = [collections.Counter() for _ in range(4)]; errors = []; order_of = [[] for _ in range(4)]; checks = []
            def write(k):
                w = Wire(P + 2); i = 0
                while time.time() < stop:
                    key = (i * 7919) % ROWS + 1; i += 1
                    try: w.query(f"UPDATE t{k} SET n = n + 1 WHERE id = {key}")
                    except Exception as e: errors.append(repr(e)[:200]); return
                    want[k][key] += 1; order_of[k].append((round(time.time(), 3), key))
            ts = [threading.Thread(target=write, args=(k,)) for k in range(4)]; [t.start() for t in ts]
            while time.time() < stop - 1:
                time.sleep(2); a = time.time(); s = http(P, "/checkpoint", {})[0]; checks.append((round(a, 3), round(time.time(), 3), s))
            [t.join() for t in ts]
            before = [differs(want[k], table(k)) for k in range(4)]; graph_before = len(must(P, "SELECT rid FROM g")); killed = time.time(); p.kill(); p.wait()
            keep = os.path.abspath(f"kept"); shutil.rmtree(keep, True); shutil.copytree(W + "/a", keep)
            p = start(red, "a", P); got = [table(k) for k in range(4)]; after = [differs(want[k], got[k]) for k in range(4)]; graph_after = len(must(P, "SELECT rid FROM g"))
            ok = not any(before) and not any(after) and not errors and graph_before == graph_after == 1
            line = dict(program=name, mode=MODE, turn=turn, case=case, updates=sum(sum(w.values()) for w in want), ok=ok)
            if not ok:
                line |= dict(before_kill=before, after_kill=after, graph=[graph_before, graph_after], errors=errors[:3], killed_at=round(killed, 3), checkpoints=checks[-6:])
                for k in range(4):
                    if after[k]:
                        ids = list(after[k]["first"]); line[f"t{k}_by_index"] = {i: must(P, f"SELECT n FROM t{k} WHERE id = {i}") for i in ids}
                        line[f"t{k}_written_at"] = {i: [t for t, key in order_of[k] if key == i] for i in ids}; line[f"t{k}_last_write"] = order_of[k][-1]
                wrong += 1; Path("wrong").mkdir(exist_ok=True)
                if wrong <= 3: shutil.copytree(keep, f"wrong/{name}-{turn}-{case}"); shutil.copy(W + "/a.log", f"wrong/{name}-{turn}-{case}.log")
            print(json.dumps(line), flush=True); p.kill(); p.wait()
print("WRONG TURNS", wrong)
