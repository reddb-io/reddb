"""Cost of tree commands with many other nodes in the collection. python3 tree_cost.py FOLDER NAME=RED..."""
import json, pathlib, shutil, statistics, sys, time
from local_server import Server
base = pathlib.Path(sys.argv[1]); programs = [a.split("=", 1) for a in sys.argv[2:]]
def sql(s, q):
    code, body = s.request("POST", "/query", {"query": q}, timeout=300)
    if code != 200: raise SystemExit("%s\n%s %s" % (q[:120], code, body[:300]))
    return body
def add(s, parent, label):
    code, body = s.request("POST", "/collections/forest/trees/org/nodes", {"parent_id": parent, "node": {"label": label}}, timeout=300)
    if code not in (200, 201): raise SystemExit("insert %s %s" % (code, body[:300]))
    return body
def ids(s, known):
    found = set()
    for item in json.loads(s.request("GET", "/collections/forest/scan?limit=100000", timeout=300)[1])["items"]: found.add(item["id"])
    return found - known
print("| other nodes | state | command | " + " | ".join(n for n, _ in programs) + " |\n|---|---|---|" + "---|" * len(programs), flush=True)
for many in (2000, 20000, 100000):
    servers, trees, times = [], [], {}
    for name, red in programs:
        s = Server(red, base / name); shutil.rmtree(base / name, ignore_errors=True); s.boot(["--no-auth"]); servers.append(s)
        sql(s, "CREATE GRAPH forest"); sql(s, "CREATE TREE org IN forest ROOT LABEL company MAX_CHILDREN 200")
        root = json.loads(s.request("GET", "/collections/forest/scan")[1])["items"][0]["id"]
        add(s, root, "team"); add(s, root, "other"); nodes = []
        first = json.loads(s.request("GET", "/collections/forest/scan?limit=100")[1])["items"]
        labels = {i.get("label") or str(i): i["id"] for i in first}
        pick = lambda word: next(i["id"] for i in first if i["id"] != root and word in json.dumps(i))
        trees.append((root, pick('"team"'), pick('"other"')))
        for at in range(0, many, 1000):
            sql(s, "INSERT INTO forest NODE (label, name) VALUES " + ", ".join("('n%d', 'node')" % i for i in range(at, at + 1000)))
    def rounds(state, count):
        for r in range(count):
            for i in (range(len(servers)) if r % 2 == 0 else reversed(range(len(servers)))):
                s, (root, team, other) = servers[i], trees[i]
                def timed(what, call):
                    t = time.perf_counter(); out = call(); times.setdefault((state, what), {}).setdefault(i, []).append(1000 * (time.perf_counter() - t)); return out
                body = timed("insert a node", lambda: add(s, team, "leaf"))
                record = json.loads(body); text = json.dumps(record)
                values = record.get("result", record).get("records", [{}])[0]; values = values.get("values", values)
                node = values.get("node_id") or values.get("entity_id") or values.get("id")
                if not node: raise SystemExit("no id: " + text[:400])
                timed("move a node", lambda: sql(s, "TREE MOVE forest.org NODE %s TO PARENT %s" % (node, other)))
                timed("validate", lambda: sql(s, "TREE VALIDATE forest.org"))
                timed("delete a node", lambda: sql(s, "TREE DELETE forest.org NODE %s" % node))
    rounds("in memory", 7)
    for i, (name, red) in enumerate(programs):
        s = servers[i]; s.process.terminate(); s.process.wait(120)
        if name.startswith("v"): continue
        s.boot(["--no-auth"])
    keep = [i for i, (n, _) in enumerate(programs) if not n.startswith("v")]   # the old version cannot use a tree after a restart
    alls, allt = servers, trees; servers, trees = [servers[i] for i in keep], [trees[i] for i in keep]
    rounds("after a restart", 7); 
    for (state, what), by in times.items():
        cells = []
        for i in range(len(programs)):
            j = i if state == "in memory" else (keep.index(i) if i in keep else None)
            cells.append("%.1f ms" % statistics.median(by[j]) if j in by else "fails")
        print("| {:,} | {} | {} | {} |".format(many, state, what, " | ".join(cells)), flush=True)
    for s in alls: s.stop()
