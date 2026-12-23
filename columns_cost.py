# python3 columns_cost.py RED NEW_FOLDER [COLLECTIONS=50] [DOCUMENTS_EACH=20000]
# time and peak memory of red.columns after a restart. Linux only. Needs an empty folder; removes nothing.
import json, os, subprocess, sys, time, urllib.request
RED, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
N, EACH = (int(sys.argv[3]) if len(sys.argv) > 3 else 50), (int(sys.argv[4]) if len(sys.argv) > 4 else 20000)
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
p = start(); t = time.monotonic()
for c in range(N):
    query(f"CREATE DOCUMENT docs{c}")
    for a in range(0, EACH, 1000): query(f"INSERT INTO docs{c} DOCUMENT VALUES " + ", ".join(f"({doc(c, i)})" for i in range(a, min(a + 1000, EACH))))
print(f"{N} collections, {N * EACH} documents, written in {time.monotonic() - t:.0f} s", flush=True)
post("/checkpoint", {}); p.terminate(); p.wait(300)
print(f"data file {os.path.getsize(OUT + '/data.rdb') / 1e6:.0f} MB")
for name, sql in (("all collections", "SELECT * FROM red.columns"), ("one collection", "SELECT * FROM red.columns WHERE collection = 'docs7'")):
    p = start(); time.sleep(2); before = mem(p)
    for call in ("first", "second", "third"):
        t = time.monotonic(); answer = query(sql + f" -- {call}"); ms = (time.monotonic() - t) * 1000; rows = answer["result"]["records"]
        late = sum('"late"' in json.dumps(r) for r in rows)
        print(f"{name}, {call} call: {ms:.0f} ms, {len(rows)} rows, {late} times the field of the last document, memory now {mem(p)[0]} MB, peak {mem(p)[1]} MB (before the calls {before[0]} MB, peak {before[1]} MB)", flush=True)
    p.terminate(); p.wait(300)
