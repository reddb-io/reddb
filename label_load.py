"""label_load.py PROGRAM FOLDER NAME NODES   B-206: a large graph. Time of the first edge by label after a start and of the next ones, memory, and single DELETEs of a table next to the graph. Made-up data."""
import atexit, json, re, shutil, sys, time; from pathlib import Path
prog, folder, name, nodes = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
sys.argv = [sys.argv[0], prog, folder, "none"]; exec((Path(__file__).parent / "lost_list.py").read_text("utf8").split("for case in cases:")[0])
d = base / f"load-{name}"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); atexit.register(lambda: s.p.kill())
def rss(): return round(int(re.search(r"VmRSS:\s+(\d+)", Path(f"/proc/{s.p.pid}/status").read_text())[1]) / 1024)
def ms(sql):
    t = time.perf_counter()
    try: s.q(sql); err = None
    except Exception as e: err = str(e).split("query error: ")[-1][:90]
    return round((time.perf_counter() - t) * 1e3, 2), err
def edges(first, n): r = sorted(ms(f"INSERT INTO g EDGE (from, to, label) VALUES ('n_{i}', 'n_{i + 1}', 'NEXT')")[0] for i in range(first, first + n)); return dict(median=r[n // 2], slowest=r[-1])
def deletes(n): r = sorted(ms(f"DELETE FROM t WHERE id = {i}")[0] for i in range(n)); return dict(median=r[n // 2], slowest=r[-1])
out = dict(program=name, nodes=nodes); s.q("CREATE GRAPH g"); s.q("CREATE TABLE t (id INT, n INT)"); t = time.time()
for a in range(0, nodes, 500): s.q("INSERT INTO g NODE (label, node_type) VALUES " + ",".join(f"('n_{k}','S')" for k in range(a, min(a + 500, nodes))))
out["load_s"] = round(time.time() - t, 1); [s.q("INSERT INTO t (id, n) VALUES " + ",".join(f"({i},{i})" for i in range(a, a + 500))) for a in range(0, 2000, 500)]
out["edges_in_memory_ms"] = edges(10, 300); out["deletes_ms"] = deletes(300); s.post("/checkpoint", {}); s.post("/checkpoint", {}); s.p.terminate(); s.p.wait(); s = Server(d); s.q("SELECT COUNT(*) AS n FROM t")
out["mb_before"] = rss(); out["first_edge_ms"], out["error"] = ms("INSERT INTO g EDGE (from, to, label) VALUES ('n_5', 'n_6', 'NEXT')"); out["mb_after"] = rss(); out["next_edges_ms"] = edges(1000, 300)
[s.q("INSERT INTO t (id, n) VALUES " + ",".join(f"({i},{i})" for i in range(a, a + 500))) for a in range(0, 2000, 500)]; out["deletes_after_ms"] = deletes(300); print(json.dumps(out), flush=True)
