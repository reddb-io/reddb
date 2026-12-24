"""waits.py SECONDS NAME=PROGRAM NAME=PROGRAM    B-199: longest wait of writers while checkpoints run, with (none) no graph insert, (rollback) one rolled back, (open) one in an open transaction. Loopback, made-up data."""
import sys; from pathlib import Path
seconds, programs = int(sys.argv[1]), [a.split("=", 1) for a in sys.argv[2:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split('if sys.argv[1] == "speed"')[0])
ROWS = 300_000
for turn, (name, red) in enumerate([programs[0], programs[1], programs[1], programs[0]]):
    for case in ("none", "rollback", "open"):
        shutil.rmtree(W, True); p = start(red, "a", P); c = Wire(P + 2)
        for t in range(9): c.query(f"CREATE TABLE t{t} (id INT PRIMARY KEY, n INT, txt TEXT)")
        for t in range(9):
            for s in range(0, ROWS if t == 0 else 20_000, 500): c.query(f"INSERT INTO t{t} (id, n, txt) VALUES " + ",".join(f"({i + 1}, 0, 'some text of row {i}')" for i in range(s, s + 500)))
        c.query("CREATE GRAPH g"); c.query("INSERT INTO g NODE (label, node_type) VALUES ('a', 'S')"); http(P, "/checkpoint", {}); http(P, "/checkpoint", {})
        other = Wire(P + 2)
        if case != "none": other.query("BEGIN"); other.query("INSERT INTO g NODE (label, node_type) VALUES ('b', 'S')")
        if case == "rollback": other.query("ROLLBACK")
        stop = time.time() + seconds; waits, took, done = [], [], [0] * 4
        def write(k):
            w = Wire(P + 2); i = 0; mine = []
            while time.time() < stop: t = time.perf_counter(); w.query(f"UPDATE t{k} SET n = n + 1 WHERE id = {(i * 7919) % 20000 + 1}"); mine.append(time.perf_counter() - t); i += 1; time.sleep(.001)
            done[k] = i; waits.extend(mine)
        ts = [threading.Thread(target=write, args=(k,)) for k in range(4)]; [t.start() for t in ts]
        while time.time() < stop - 3: time.sleep(2); t = time.time(); http(P, "/checkpoint", {}); took.append(time.time() - t)
        [t.join() for t in ts]; waits.sort(); a = [must(P, f"SELECT SUM(n) AS s, COUNT(*) AS c FROM t{k}")[0] for k in range(4)]; p.kill(); p.wait(); p = start(red, "a", P); b = [must(P, f"SELECT SUM(n) AS s, COUNT(*) AS c FROM t{k}")[0] for k in range(4)]; g = len(must(P, "SELECT rid FROM g")); p.kill(); p.wait()
        print(json.dumps(dict(program=name, turn=turn, case=case, updates=sum(done), p50_ms=round(waits[len(waits) // 2] * 1e3, 2), p99_ms=round(waits[len(waits) * 99 // 100] * 1e3, 1), longest_ms=round(waits[-1] * 1e3), checkpoint_s=dict(median=round(sorted(took)[len(took) // 2], 2), longest=round(max(took), 2), n=len(took)), right=a == b and [x["s"] for x in a] == done and g == 1, sent=done, before=[x["s"] for x in a], after=[x["s"] for x in b], rows=[x["c"] for x in b], graph=g)), flush=True)
