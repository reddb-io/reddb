"""checkpoint-compare.py ROWS PROGRAM   B-895: a checkpoint that compares a whole table with its saved rows.  Linux; loopback, made-up data."""
import sys
from pathlib import Path
total, red = int(sys.argv[1]), sys.argv[2]
sys.argv = ["commits.py", "none"]
exec(Path(__file__).with_name("commits.py").read_text("utf8").split("\nif sys.argv[1]")[0])
W = os.path.abspath("wcompare")
def checkpoint(p, what):
    log = Path(f"{W}/a.log"); before = log.read_text(errors="replace").count("republishes a whole collection"); a = cpu(p); t = time.time(); s, body = http(P, "/checkpoint", {}); took = time.time() - t
    if s != 200: raise SystemExit(f"checkpoint {s} {body[:300]}")
    whole = log.read_text(errors="replace").count("republishes a whole collection") - before
    print(f"CHECKPOINT {role}, {what}: {took:.2f} s, {cpu(p) - a:.2f} s of CPU, whole copies {whole}", flush=True)
for role in ("single", "primary"):
    shutil.rmtree(W, True); extra = ["--role", "primary"] if role == "primary" else []; env = {"RUST_LOG": "info"}
    p = start(red, "a", P, *extra, env=env); c = Wire(P + 2)
    c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
    for k in range(0, total, 500): c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i},{i % 97},'text of row {i}')" for i in range(k, k + 500)))
    checkpoint(p, "first"); checkpoint(p, "nothing changed")
    c.query(f"UPDATE t SET n = 1000 WHERE id = {total - 1}"); checkpoint(p, "1 changed row")
    for turn in (1, 2): c.query(f"UPDATE t SET n = {1000 + turn} WHERE id >= {total - 50000}"); checkpoint(p, f"the last 50,000 rows changed, turn {turn}")
    p.kill(); p.wait(); p = start(red, "a", P, *extra, env=env)
    got = must(P, "SELECT COUNT(*) AS c, SUM(n) AS s FROM t")[0]; want = (total, sum(i % 97 for i in range(total - 50000)) + 50000 * 1002)
    print("RIGHT" if (got["c"], got["s"]) == want else f"WRONG {got} {want}", flush=True); p.kill(); p.wait()
    if (got["c"], got["s"]) != want: raise SystemExit(1)
print("END")
