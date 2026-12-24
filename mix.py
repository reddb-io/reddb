"""mix.py ROWS SECONDS NAME=PROGRAM NAME=PROGRAM   Reads and writes that pass many pages, programs in the order A B B A. Loopback, made-up data."""
import sys, random; from pathlib import Path
rows, seconds, programs = int(sys.argv[1]), int(sys.argv[2]), [a.split("=", 1) for a in sys.argv[3:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split('if sys.argv[1] == "speed"')[0])
if "REDDB_MEMORY_BUDGET" in os.environ: ENV["REDDB_MEMORY_BUDGET"] = os.environ["REDDB_MEMORY_BUDGET"]
def rss(p): return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{p.pid}/status") if l.startswith("VmRSS"))
SQL = {
    "point": lambda r, n: f"SELECT id, n, txt FROM t WHERE id = {r.randrange(rows)}",
    "range": lambda r, n: (lambda a: f"SELECT SUM(n) AS s FROM t WHERE id >= {a} AND id < {a + 1000}")(r.randrange(rows - 1000)),
    "sum": lambda r, n: "SELECT SUM(n) AS s FROM t",
    "sort": lambda r, n: f"SELECT id, txt FROM t WHERE g = {r.randrange(1000)} ORDER BY id LIMIT 20",
    "insert": lambda r, n: f"INSERT INTO w (id, n, txt) VALUES " + ",".join(f"({n * 100 + i}, {r.randrange(10**6)}, '{'y' * 100}')" for i in range(100)),
}
def phase2(p, kind, clients):
    count = [0] * clients; waits = []; stop = time.time() + seconds
    def run(k):
        c = Wire(P + 2); r = random.Random(k); i = 0; mine = []
        while time.time() < stop: t = time.perf_counter(); c.query(SQL[kind](r, seen[0] + i * clients + k)); mine.append(time.perf_counter() - t); i += 1
        count[k] = i; waits.extend(mine)
    a = cpu(p); t = time.time(); ts = [threading.Thread(target=run, args=(k,)) for k in range(clients)]; [x.start() for x in ts]; [x.join() for x in ts]
    took = time.time() - t; n = sum(count); waits.sort(); seen[0] += (max(count) + 1) * clients
    return dict(per_s=round(n / took, 1), cpu_us=round((cpu(p) - a) / n * 1e6), p50_ms=round(waits[n // 2] * 1e3, 2), p99_ms=round(waits[n * 99 // 100] * 1e3, 2), rss=rss(p))
for turn, (name, red) in enumerate([programs[0], programs[1], programs[1], programs[0]]):
    shutil.rmtree(W, True); p = start(red, "a", P); c = Wire(P + 2); seen = [0]; c.query("SET CONFIG runtime.result_cache.enabled = false")
    c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, g INT, txt TEXT)"); c.query("CREATE INDEX by_g ON t (g) USING BTREE"); c.query("CREATE TABLE w (id INT PRIMARY KEY, n INT, txt TEXT)"); c.query("CREATE INDEX by_n ON w (n) USING BTREE")
    t = time.time(); a = cpu(p)
    for s in range(0, rows, 1000): c.query("INSERT INTO t (id, n, g, txt) VALUES " + ",".join(f"({i}, 1, {i * 7919 % 1000}, '{'x' * 100}')" for i in range(s, s + 1000)))
    print("MIX", json.dumps(dict(program=name, turn=turn, kind="load", per_s=round(rows / (time.time() - t)), cpu_us=round((cpu(p) - a) / rows * 1e6, 1))), flush=True)
    http(P, "/checkpoint", {}); p.terminate(); p.wait(); p = start(red, "a", P); Wire(P + 2).query("SET CONFIG runtime.result_cache.enabled = false")
    for kind in SQL:
        for clients in (1, 8): print("MIX", json.dumps(dict(program=name, turn=turn, kind=kind, clients=clients, **phase2(p, kind, clients))), flush=True)
    print("RIGHT" if must(P, "SELECT SUM(n) AS s FROM t")[0]["s"] == rows else "WRONG", flush=True); p.kill(); p.wait()
