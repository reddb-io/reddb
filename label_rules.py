"""label_rules.py PROGRAM FOLDER  B-206: what an edge by label finds after UPDATE, DELETE, ROLLBACK, inside transactions; before a checkpoint, after one and after a restart."""
import atexit, shutil, sys, json; from pathlib import Path
prog, folder = sys.argv[1], sys.argv[2]
sys.argv = [sys.argv[0], prog, folder, "none"]; exec((Path(__file__).parent / "lost_list.py").read_text("utf8").split("for case in cases:")[0])
d = base / "rules"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); atexit.register(lambda: s.p.kill())
def run(sql):
    try: r = s.q(sql); return [x["values"] for x in r["result"]["records"]] or r.get("affected_rows", "ok")
    except Exception as e: return "ERROR " + str(e).split("query error: ")[-1][:110]
def edge(a, b="z"): return str(run(f"INSERT INTO g EDGE (from, to, label) VALUES ('{a}', '{b}', 'NEXT') RETURNING *"))[:150]
def show(when):
    print("==", when)
    for a in ("plain", "old", "new", "gone", "twice", "back", "never"): print(f"  {a:6}", edge(a))
s.q("CREATE GRAPH g"); s.q("INSERT INTO g NODE (label, node_type) VALUES ('z','S'),('plain','S'),('old','S'),('gone','S'),('twice','S'),('back','S')")
print("update", run("UPDATE g NODES SET label = 'new' WHERE label = 'old'")); print("delete", run("DELETE FROM g WHERE label = 'gone'"))
print(run("BEGIN; DELETE FROM g WHERE label = 'back'; ROLLBACK")); print(run("INSERT INTO g NODE (label, node_type) VALUES ('twice','S')"))
print("nodes", run("SELECT rid, label FROM g"))
show("in memory"); s.post("/checkpoint", {}); s.post("/checkpoint", {}); show("after a checkpoint"); s.p.kill(); s.p.wait(); s = Server(d); show("after a kill and a start")
print("one more 'plain' in memory", run("INSERT INTO g NODE (label, node_type) VALUES ('plain','S')")); print("  plain", edge("plain"))
