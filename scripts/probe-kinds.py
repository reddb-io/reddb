#!/usr/bin/env python3
"""Three things that check-replica-kinds.py has found, each alone, with one client and no load:
the count of a sketch, a node found by its label, and the properties of a node on a replica."""
import argparse, importlib.util, json, pathlib, signal, time


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), pathlib.Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


kinds = load("check-replica-kinds")
base = kinds.base
parser = argparse.ArgumentParser()
parser.add_argument("--binary", required=True)
parser.add_argument("--dir", default="out")
o, _ = parser.parse_known_args()
o.binary, o.env, o.preload = str(pathlib.Path(o.binary).resolve()), [], None
work = pathlib.Path(o.dir).resolve() / f"probe-{pathlib.Path(o.binary).name}"
work.mkdir(parents=True)


def state(line):
    out = []
    for sql in ("SKETCH COUNT s 'x'", "SELECT label, n FROM g", "INSERT INTO g EDGE (label, from, to) VALUES ('later', 'a', 'b')", "MATCH (a)-[e]->(b) RETURN a, e, b"):
        error, rows = line.ask(sql)
        out.append(error or json.dumps(rows)[:330])
    return out


def show(title, server):
    line = kinds.Line(server.http)
    for text in state(line):
        print(f"{title} | {text}", flush=True)
    line.close()


for role in ((), ("--role", "primary")):
    for way in ("kill", "checkpoint, kill", "clean stop"):
        title = f"{'primary' if role else 'single'}, {way}"
        server = base.Server(o, work / title.replace(", ", "-").replace(" ", "-"), work, title.replace(", ", "-").replace(" ", "-"), role)
        server.launch(); server.wait_ready().close()
        line = kinds.Line(server.http)
        for sql in ("CREATE SKETCH s", "CREATE GRAPH g", "INSERT INTO g NODE (label, n) VALUES ('a', 1)", "INSERT INTO g NODE (label, n) VALUES ('b', 2)",
                    "INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'a', 'b')", "SKETCH ADD s 'x'", "SKETCH ADD s 'x'", "SKETCH ADD s 'x'"):
            line.must(sql)
        show(title + ", before", server)
        if way.startswith("checkpoint"):
            print(title, line.request("POST", "/checkpoint", {})[0], flush=True)
        for number in (1, 2):
            server.end(signal.SIGTERM if way == "clean stop" else signal.SIGKILL)
            server.launch(); server.wait_ready().close()
            show(f"{title}, start {number}", server)
        server.end()

server = base.Server(o, work / "p", work, "p", ("--role", "primary"))
replica = base.Server(o, work / "r", work, "r", ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}"))
server.launch(); server.wait_ready().close()
line = kinds.Line(server.http)
for sql in ("CREATE TABLE marker (id INTEGER PRIMARY KEY)", "CREATE GRAPH g", "INSERT INTO g NODE (label, n) VALUES ('a', 1)", "INSERT INTO g NODE (label, n) VALUES ('b', 2)"):
    line.must(sql)
replica.launch(); replica.wait_ready().close()
marker = 0


def compare(title):
    global marker
    marker += 1
    kinds.Line(server.http).must(f"INSERT INTO marker (id) VALUES ({marker})")
    end = time.monotonic() + 60
    while time.monotonic() < end and not kinds.Line(replica.http).ask(f"SELECT id FROM marker WHERE id = {marker}")[1]:
        time.sleep(0.05)
    one, two = (kinds.text_of(kinds.Line(x.http).must("SELECT label, n, node_type FROM g")) for x in (server, replica))
    print(f"replica, {title} | {'the same' if one == two else 'DIFFERENT'} | {one} | {two}", flush=True)


compare("connected")
line.must("INSERT INTO g NODE (label, n) VALUES ('c', 3)"); compare("a node later")
line.must("INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'a', 'b')"); compare("an edge later")
print("replica, checkpoint of the replica", kinds.Line(replica.http).request("POST", "/checkpoint", {}), flush=True); compare("after its checkpoint")
line.request("POST", "/checkpoint", {}); compare("after a checkpoint of the primary")
server.end(); server.launch(); server.wait_ready().close(); compare("after a kill of the primary")
replica.end(); replica.launch(); replica.wait_ready().close(); compare("after a kill of the replica")
server.end(signal.SIGTERM); server.launch(); server.wait_ready().close(); compare("after a clean stop of the primary")
for one in (server, replica):
    one.end()
