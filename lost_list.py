"""When does the server stop asking for checkpoints?   python lost_list.py PROGRAM FOLDER [CASE...]     (made-up rows, one client, HTTP)
Every case: 60,000 rows in statements of 2,000 and a checkpoint, so the table is saved. Then
  small    200,000 rows in statements of 2,000
  one-big  ONE statement of 20,000 rows (more than the 16,384 changes the server remembers), then 200,000 rows in statements of 200
  control  one statement of 12,000 rows, then the same 200,000 rows in statements of 200
Prints for the second part: checkpoints of t, rows still only in the log at the end (from the log size), then kill -> start -> count."""
import http.client, json, os, re, shutil, signal, socket, subprocess, sys, time
from pathlib import Path
red, base = sys.argv[1], Path(sys.argv[2]); cases = sys.argv[3:] or ["small", "one-big", "control"]
def port(): s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p
class Server:
    def __init__(self, d):
        self.d, self.port = d, port(); self.out = open(d / "server.log", "ab"); self.t = time.time()
        env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
        self.p = subprocess.Popen([red, "server", "--path", str(d / "d.rdb"), "--http", "--http-bind", f"127.0.0.1:{self.port}"], stdout=self.out, stderr=self.out, env=env)
        while True:
            try: self.q("SELECT 1 AS x"); break
            except (OSError, http.client.HTTPException, RuntimeError):
                assert self.p.poll() is None, "server stopped"; time.sleep(.02)
        self.ready = time.time() - self.t
    def post(self, path, body):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=300); c.request("POST", path, json.dumps(body), {"content-type": "application/json"}); r = c.getresponse(); b = r.read().decode(); c.close()
        if r.status != 200: raise RuntimeError(f"{r.status} {b[:300]}")
        return json.loads(b)
    def q(self, sql): r = self.post("/query", {"query": sql}); assert r.get("ok"), str(r)[:300]; return r
    def one(self, sql): return list(self.q(sql)["result"]["records"][0]["values"].values())[0]
    def log(self): return re.sub(r"\x1b\[[0-9;]*m", "", (self.d / "server.log").read_text("utf8", "replace")).splitlines()
def rows(a, n): return "INSERT INTO t (id, grp, name, v, txt) VALUES " + ",".join(f"({j},{j % 1000},'n{j}',{j}.5,'some longer text of row {j} that is never searched')" for j in range(a, a + n))
def load(s, a, total, step):
    worst = 0
    for i in range(a, a + total, step): t = time.time(); s.q(rows(i, step)); worst = max(worst, time.time() - t)
    return a + total, worst
mb = lambda d: round(sum(f.stat().st_size for f in d.rglob("*") if f.is_file() and f.name != "server.log") / 1e6, 1)
wal = lambda d: round(sum(f.stat().st_size for f in d.rglob("*") if f.is_file() and "wal" in f.name.lower()) / 1e6, 1)
for case in cases:
    d = base / case; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d)
    try:
        s.q("CREATE TABLE t (id INT, grp INT, name TEXT, v FLOAT, txt TEXT)"); n, _ = load(s, 0, 60_000, 2_000); s.post("/checkpoint", {}); at = len(s.log()); t = time.time()
        if case == "one-big": n, w1 = load(s, n, 20_000, 20_000)
        if case == "control": n, w1 = load(s, n, 12_000, 12_000)
        mid = len(s.log()); n, worst = load(s, n, 200_000, 2_000 if case == "small" else 200); took = time.time() - t; time.sleep(3)
        L = s.log()[mid:]; held = [int(m[1]) for l in L if (m := re.search(r"checkpoint held writers held_ms=(\d+)", l))]; cold = [l for l in L if 'applied cold delta collection="t"' in l]; copies = [l[l.find("collection="):][:140] for l in L if "whole collection" in l]
        print(json.dumps({"case": case, "rows": n, "seconds": round(took, 1), "longest_ms": round(worst * 1000), "logged_holds": len(held), "held_ms": held[-5:], "deltas_of_t": len(cold), "copies": copies, "wal_mb": wal(d), "all_mb": mb(d)}), flush=True)
        s.p.kill(); s.p.wait(); s = Server(d); t = time.time(); got = s.one("SELECT COUNT(*) AS n FROM t"); at = len(s.log())
        r = {"case": case, "after_kill_start_s": round(s.ready, 2), "count_s": round(time.time() - t, 2), "right": got == n}
        t = time.time(); s.post("/checkpoint", {}); r["next_checkpoint_s"] = round(time.time() - t, 2); r["copies"] = [l[l.find("collection="):][:140] for l in s.log()[at:] if "whole collection" in l]; r["all_mb"] = mb(d); r["wal_mb"] = wal(d); print(json.dumps(r), flush=True)
        if case == cases[-1]: print([l[28:600] for l in s.log() if "cold delta" in l][-1:])
    finally: s.p.kill(); s.p.wait(); s.out.close()
