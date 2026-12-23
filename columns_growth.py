# python3 columns_growth.py NEW_FOLDER NAME=RED [NAME=RED ...]
# memory of the server after each of 20 calls of red.columns, on the same data. Linux only. Needs an empty folder; removes nothing.
import json, os, subprocess, sys, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); SERVERS = [x.split("=", 1) for x in sys.argv[2:]]; RED = SERVERS[0][1]
N, EACH = 50, 20000
PORT = int(os.environ.get("PORT", 56410)); os.makedirs(OUT)
def post(path, body):
    r = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(r, timeout=900) as x: return json.loads(x.read())
def query(sql): return post("/query", {"query": sql})
def start():
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([RED, "server", "--path", OUT + "/data.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT+1}", "--wire-bind", f"127.0.0.1:{PORT+2}"], env=env, stdin=subprocess.DEVNULL, stdout=open(OUT + "/server.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        try: urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health", timeout=5); return p
        except Exception:
            if p.poll() is not None: sys.exit("no start, read server.log")
            time.sleep(.2)
    sys.exit("no answer")
def mem(p):
    s = open(f"/proc/{p.pid}/status").read(); f = lambda k: int(s.split(k + ":")[1].split()[0]) // 1024
    return f("VmRSS"), f("VmHWM")
def doc(c, i): return json.dumps({"title": f"Document {i} of {c}", "author": f"user{i * 7919 % 5000}", "stars": i % 6, "price": i * 1.25, "active": i % 3 == 0, "tags": [f"t{i % 40}", f"u{i % 90}"], "address": {"city": f"City {i % 300}", "zip": i % 99999}, "note": f"{i * 2654435761 % 2**32:08x} " * 8, **({"late": i} if i == EACH - 1 else {})})
p = start()
for c in range(N):
    query(f"CREATE DOCUMENT docs{c}")
    for a in range(0, EACH, 1000): query(f"INSERT INTO docs{c} DOCUMENT VALUES " + ", ".join(f"({doc(c, i)})" for i in range(a, min(a + 1000, EACH))))
post("/checkpoint", {}); p.terminate(); p.wait(300)
for name, RED in SERVERS:
    p = start(); time.sleep(2); memory = [mem(p)[0]]; times = []
    for call in range(20):
        t = time.monotonic(); rows = len(query(f"SELECT * FROM red.columns -- {name} {call}")["result"]["records"]); times.append(round(time.monotonic() - t, 2)); memory.append(mem(p)[0])
    time.sleep(60)
    print(f"{name}: {rows} rows, seconds {times}")
    print(f"  MB before and after each call {memory}, 60 s later {mem(p)[0]}, peak {mem(p)[1]}", flush=True)
    p.terminate(); p.wait(300)
