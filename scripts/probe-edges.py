#!/usr/bin/env python3
"""When do the first nodes of a graph lose their properties on a replica? And what does a kill do to a sketch after a checkpoint?"""
import argparse, importlib.util, pathlib, threading, time

spec = importlib.util.spec_from_file_location("kinds", pathlib.Path(__file__).with_name("check-replica-kinds.py"))
kinds = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kinds)
base = kinds.base
parser = argparse.ArgumentParser()
parser.add_argument("--binary", required=True)
parser.add_argument("--dir", default="out")
o, _ = parser.parse_known_args()
o.binary, o.env, o.preload = str(pathlib.Path(o.binary).resolve()), [], None
work = pathlib.Path(o.dir).resolve() / f"edges-{pathlib.Path(o.binary).name}"
work.mkdir(parents=True)


def pair(name):
    server = base.Server(o, work / f"{name}-p", work, f"{name}-p", ("--role", "primary"))
    replica = base.Server(o, work / f"{name}-r", work, f"{name}-r", ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}"))
    server.launch(); server.wait_ready().close()
    return server, replica


def edges(server, clients, seconds):
    end, done = time.monotonic() + seconds, []

    def work_on():
        line = kinds.Line(server.http)
        while time.monotonic() < end:
            error, _ = line.ask("INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'a', 'b')")
            done.append(error)
    threads = [threading.Thread(target=work_on) for _ in range(clients)]
    [t.start() for t in threads]; [t.join() for t in threads]
    return f"{sum(e is None for e in done)} edges, {sum(e is not None for e in done)} refused"


for before in ("replica from the start", "replica after the nodes", "replica after the nodes and other rows"):
    server, replica = pair(before.replace(" ", "-"))
    marker = [0]

    def compare(title):
        marker[0] += 1
        kinds.Line(server.http).must(f"INSERT INTO marker (id) VALUES ({marker[0]})")
        end = time.monotonic() + 60
        while time.monotonic() < end and not kinds.Line(replica.http).ask(f"SELECT id FROM marker WHERE id = {marker[0]}")[1]:
            time.sleep(0.05)
        one, two = ([row for row in kinds.Line(x.http).must("SELECT rid, label, n, node_type FROM g") if row["label"] in "ab"] for x in (server, replica))
        print(f"{before}, {title} | {'the same' if one == two else 'DIFFERENT'} | {one if one != two else ''} | {two if one != two else ''}", flush=True)

    line = kinds.Line(server.http)
    if before == "replica from the start":
        replica.launch(); replica.wait_ready().close()
    for sql in ("CREATE TABLE marker (id INTEGER PRIMARY KEY)", "CREATE GRAPH g", "INSERT INTO g NODE (label, n) VALUES ('a', 1)", "INSERT INTO g NODE (label, n) VALUES ('b', 2)"):
        line.must(sql)
    if before.endswith("rows"):
        for sql in kinds.SETUP[1:]:
            line.must(sql)
    if before != "replica from the start":
        replica.launch(); replica.wait_ready().close()
    compare("connected")
    print(edges(server, 1, 0.3)); compare("edges of one client")
    print(edges(server, 24, 1)); compare("edges of 24 clients")
    server.end(); server.launch(); server.wait_ready().close(); compare("after a kill of the primary")
    print(edges(server, 24, 1)); compare("edges of 24 clients again")
    print("checkpoint", kinds.Line(server.http).request("POST", "/checkpoint", {})[0]); compare("after a checkpoint of the primary")
    print(edges(server, 24, 1)); compare("edges after it")
    print("checkpoint", kinds.Line(server.http).request("POST", "/checkpoint", {})[0])
    server.end(); server.launch(); server.wait_ready().close(); compare("after a kill behind a checkpoint")
    print("B-976, nodes from the file:", edges(server, 24, 1)); compare("edges of 24 clients to nodes from the file")
    replica.end(); replica.launch(); replica.wait_ready().close(); compare("after a kill of the replica")
    server.end(); replica.end()

for title, role in (("single", ()), ("primary", ("--role", "primary"))):
    server = base.Server(o, work / f"sketch-{title}", work, f"sketch-{title}", role)
    server.launch(); server.wait_ready().close()
    line = kinds.Line(server.http)
    for sql in ("CREATE SKETCH s", "CREATE HLL h", "CREATE FILTER f", "SKETCH ADD s 'x'"):
        line.must(sql)
    print("checkpoint", line.request("POST", "/checkpoint", {})[0])
    for sql in ("SKETCH ADD s 'x'", "SKETCH ADD s 'x'", "HLL ADD h 'x'", "FILTER ADD f 'x'"):
        line.must(sql)
    print(f"{title} | sketch, three added, one before a checkpoint | {line.must('''SKETCH COUNT s 'x' ''')}")
    server.end(); server.launch(); server.wait_ready().close()
    print(f"{title} | after a kill | {kinds.Line(server.http).must('''SKETCH COUNT s 'x' ''')}", flush=True)
    server.end()
