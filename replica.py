"""replica.py SECONDS NAME=PROGRAM NAME=PROGRAM   B-611: single writes on a primary with a connected replica, programs in the order A B B A. Loopback, made-up data."""
import sys; from pathlib import Path
seconds, programs = int(sys.argv[1]), [a.split("=", 1) for a in sys.argv[2:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split('if sys.argv[1] == "speed"')[0])
def log_mb(name): return round(sum(f.stat().st_size for f in Path(W, name).rglob("*") if f.is_file() and "logical" in f.name) / 1e6, 1)
TEXT = "x" * 120
class Rows(Wire):
    def query(self, sql): super().query(sql.replace("(id, n) VALUES (", "(id, n, txt) VALUES (").replace(", 0)", f", 0, '{TEXT}')") if sql.startswith("INSERT") else sql)
def worst(p, kind, clients, first):
    done, r = phase(p, kind, clients, first, seconds); r["log_mb"] = log_mb("a"); return done, r
load = Wire; Wire = Rows
for turn, (name, red) in enumerate([programs[0], programs[1], programs[1], programs[0]]):
    shutil.rmtree(W, True); a = start(red, "a", P, "--role", "primary"); b = start(red, "b", P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
    c = load(P + 2); c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
    for s in range(0, 10000, 500): c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i + 1}, 0, 'a')" for i in range(s, s + 500)))
    n, rows, updates = 10001, 10000, 0
    for clients in (1, 8):
        done, r = worst(a, "insert", clients, n); rows += done; n += done + clients * 5000 + 10**6; print("SPEED", json.dumps(dict(program=name, turn=turn, kind="insert", clients=clients, **r)), flush=True)
        done, r = worst(a, "update", clients, 0); updates += done; print("SPEED", json.dumps(dict(program=name, turn=turn, kind="update", clients=clients, **r)), flush=True)
    want, t = {"c": rows, "s": updates}, time.time(); q = {"query": "SELECT COUNT(*) AS c, SUM(n) AS s FROM t"}; got = None
    while time.time() - t < 600 and got != want:
        s, x = http(P + 10, "/query", q); got = json.loads(x)["result"]["records"][0]["values"] if s == 200 else x[:200]; time.sleep(.5)
    here = must(P, q["query"])[0]; print("RIGHT" if here == want == got else f"WRONG want {want} primary {here} replica {got}", f"replica had all after {time.time() - t:.1f} s, log {log_mb('a')} MB", flush=True)
    for x in (a, b): x.kill(); x.wait()
