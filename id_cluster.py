"""A server of a cluster takes over a table that it only copied. Does WHERE id = ... find the old rows after the next INSERT?
id_cluster.py name=PROGRAM...    three servers on this machine, throwaway data"""
import json, os, sys, time

ARGS = sys.argv[1:]
source = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "range_owner.py"), encoding="utf-8").read()
sys.argv = [sys.argv[0]]
exec(source.split("\nwrong = 0\n")[0])


def records(port, sql):
    status, text = query(port, sql)
    if status != 200: raise SystemExit(f"FAILED: {sql[:80]}: {status} {text[:300]}")
    return json.loads(text)


wrong = {}
for program, path in (a.split("=", 1) for a in ARGS):
    cluster = Cluster(path); wrong[program] = 0
    try:
        first, second = cluster.nodes[0][0], cluster.nodes[1][0]
        status, text = query(first, "CREATE TABLE warm (id INTEGER PRIMARY KEY, n INTEGER)", 120)
        if status != 200: raise SystemExit(f"FAILED: no cluster: {status} {text[:500]}\n" + open(os.path.join(cluster.root, "node-1.log")).read()[-2500:])
        print("| Program | Table | full read | SELECT | COUNT | UPDATE | DELETE of 5 old and 1 new row |\n|---|---|---|---|---|---|---|")
        for name, key in (("plain", "INTEGER"), ("keyed", "INTEGER PRIMARY KEY")):
            records(first, f"CREATE TABLE {name} (id {key}, n INTEGER)")
            if cluster.move(name, "node-1") != "ok": raise SystemExit("FAILED: move to node-1")
            records(first, f"INSERT INTO {name} (id, n) VALUES " + ", ".join(f"({i}, 0)" for i in range(400)))
            moved = cluster.move(name, "node-2")
            if moved != "ok": raise SystemExit(f"FAILED: move to node-2: {moved}")
            records(second, f"INSERT INTO {name} (id, n) VALUES (1000, 0)")
            full = {int(r["values"]["id"]) for r in records(second, f"SELECT id, n FROM {name}")["result"]["records"]}
            found = dict.fromkeys(("SELECT", "COUNT", "UPDATE", "DELETE"), 0)
            for i in (0, 7, 200, 333, 399, 1000):
                found["SELECT"] += len(records(second, f"SELECT id FROM {name} WHERE id = {i}")["result"]["records"])
                found["COUNT"] += int(records(second, f"SELECT COUNT(*) AS c FROM {name} WHERE id = {i}")["result"]["records"][0]["values"]["c"])
                found["UPDATE"] += int(records(second, f"UPDATE {name} SET n = 1 WHERE id = {i}").get("affected_rows", -100))
                found["DELETE"] += int(records(second, f"DELETE FROM {name} WHERE id = {i}").get("affected_rows", -100))
            right = len(full) == 401 and all(v == 6 for v in found.values())
            wrong[program] += not right
            print(f"| {program} | {key} | {len(full)} of 401 | " + " | ".join(str(v) for v in found.values()) + f" | {'right' if right else 'WRONG'}", flush=True)
    finally:
        cluster.stop()
print("RESULT tables that are not right:", wrong)
sys.exit(1 if wrong.get("repaired") else 0)
