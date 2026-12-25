#!/usr/bin/env python3
"""Which one-row UPDATE takes the short way? Prints the name that the HTTP answer gives, for a single server, a primary, and a primary with a replica."""
import argparse, collections, importlib.util, json, pathlib, sys, threading
spec = importlib.util.spec_from_file_location("crash_safety", pathlib.Path(__file__).with_name("check-crash-safety.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
parser = argparse.ArgumentParser()
parser.add_argument("--binary", required=True)
parser.add_argument("--dir", default="out")
o, _ = parser.parse_known_args()
o.binary, o.env, o.preload = str(pathlib.Path(o.binary).resolve()), [], None
work = pathlib.Path(o.dir).resolve() / "probe"
work.mkdir(parents=True)
TRY = [("counter, parameter", "UPDATE counter SET n = n + 1 WHERE id = $1", [1]),
       ("counter, text", "UPDATE counter SET n = n + 1 WHERE id = 1", None),
       ("plain, parameter", "UPDATE plain SET n = $1 WHERE id = $2", [5, 1]),
       ("plain without NOT NULL", "UPDATE loose SET n = $1 WHERE id = $2", [5, 1]),
       ("item, parameters", "UPDATE item SET ver = $1, chk = $2 WHERE id = $3", [3, 4, 1])]


def look(server, title):
    line = base.Http(server.http)
    for name, sql, params in TRY:
        seen = collections.Counter()
        for _ in range(6):
            status, text = line.post("/query", {"query": sql} if params is None else {"query": sql, "params": params})
            reply = json.loads(text)
            seen[reply.get("engine") if status == 200 else f"{status} {text[:200]}"] += 1
        print(f"{title} | {name} | {dict(seen)}", flush=True)


for title, role in (("single", ()), ("primary", ("--role", "primary"))):
    server = base.Server(o, work / title, work, title, role)
    server.launch()
    line = server.wait_ready()
    for sql in base.SCHEMA + ["CREATE TABLE plain (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)", "INSERT INTO plain (id, n) VALUES (1, 1), (2, 2)",
                              "CREATE TABLE loose (id INTEGER PRIMARY KEY, n INTEGER)", "INSERT INTO loose (id, n) VALUES (1, 1), (2, 2)",
                              "INSERT INTO item (id, owner, ver, v, note, chk) VALUES (1, 1, 1, 1, 'a', 1), (2, 1, 1, 1, 'b', 1)"]:
        base.must(line, sql)
    look(server, title)
    line.run("BEGIN"); line.run("UPDATE plain SET n = 9 WHERE id = 2")
    look(server, title + ", another client has a transaction open")
    line.run("ROLLBACK")
    look(server, title + ", after its end")
    replica = None
    if role:
        replica = base.Server(o, work / "replica", work, "replica", ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}"))
        replica.launch(); replica.wait_ready().close()
        look(server, title + ", with a replica")
    base.Http(server.http).post("/checkpoint", {})
    look(server, title + ", after a checkpoint")
    server.end(); server.launch(); line = server.wait_ready()
    look(server, title + ", after a kill")
    for one in (server, replica):
        if one:
            one.end()
