# python example.py RED    What a server with B-574 and B-577 shows about its disk. Prints text for people.
import json, os, re, shutil, signal, subprocess, sys, time, urllib.error, urllib.request
RED, P, D = os.path.abspath(sys.argv[1]), 55811, os.path.abspath("work-example"); shutil.rmtree(D, True); os.makedirs(D)

def http(path, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{P}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=120) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except Exception as e: return 0, repr(e)
def start(**env):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | env
    p = subprocess.Popen([RED, "server", "--path", D + "/data.rdb", "--role", "primary", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env=e, stdout=open(D + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(240):
        if http("/health")[0]: return p
        if p.poll() is not None: break
        time.sleep(.25)
    sys.exit("server did not start: " + open(D + "/log").read()[-3000:])
def stop(p): p.send_signal(signal.SIGTERM); p.wait(120)
def q(s): return http("/query", {"query": s})

p = start()
print(q("CREATE TABLE orders (id INT, note TEXT)")[0])
for s in range(0, 100000, 500):
    a, b = q("INSERT INTO orders (id, note) VALUES " + ",".join(f"({i}, '{'x' * 200}')" for i in range(s, s + 500)))
    if a != 200: sys.exit(b)
print("checkpoint", http("/checkpoint", {})[0], "export", http("/export", {"name": "monday"}))
for i in range(300): q(f"UPDATE orders SET note = 'changed {i}' WHERE id = {i}")
print("== GET /metrics")
print("\n".join(l for l in http("/metrics")[1].splitlines() if re.search("reddb_(disk_used|volume|db_size)", l)))
s = json.loads(http("/cluster/status")[1])
def find(o):
    if isinstance(o, dict):
        if "disk_used_bytes" in o: return o
        for v in o.values():
            if (r := find(v)) is not None: return r
print("== GET /cluster/status, storage"); print(json.dumps(find(s), indent=2))
print("== files"); print("\n".join(f"{os.path.getsize(os.path.join(r, f)):>12} {os.path.relpath(os.path.join(r, f), D)}" for r, _, fs in os.walk(D) for f in sorted(fs) if f != "log"))
stop(p)
p = start(RED_MAX_DB_SIZE_BYTES="1000000", RED_MAX_BATCH_SIZE="2")
print("== above RED_MAX_BATCH_SIZE=2:", *q("INSERT INTO orders (id, note) VALUES (1, 'a'), (2, 'b'), (3, 'c')"))
print("== above RED_MAX_DB_SIZE_BYTES=1000000:", *q("INSERT INTO orders (id, note) VALUES (1, 'a')"))
stop(p)
