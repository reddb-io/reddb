"""kills.py PRIMARY REPLICA OLD    B-696: confirmed rows after kills, with mixed programs. Loopback, made-up data, no login.
Four clients insert single rows and count single rows up all the time. Meanwhile: the replica is killed, killed again while it catches up, the primary is killed.
Then a replica that was away for 2,000 rows, then both servers continue with OLD on the same folders. Every confirmed change must be there, once, on both."""
import json, os, shutil, subprocess, sys, threading, time, urllib.error, urllib.request
A, B, OLD = map(os.path.abspath, sys.argv[1:4]); W = os.path.abspath("kills"); shutil.rmtree(W, True); PA, PB = 16200, 16210; bad = 0
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def http(port, q, timeout=60):
    r = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": q}).encode(), {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x: return x.status, json.loads(x.read())
    except urllib.error.HTTPError as e: return e.code, e.read().decode()[:200]
    except Exception as e: return 0, repr(e)[:200]
def check(what, good, more=""): global bad; bad += not good; print("PASS" if good else "FAIL", what, more, flush=True)
def start(red, name, port, *extra):
    d = f"{W}/{name}"; os.makedirs(d, exist_ok=True); log = open(f"{W}/{name}.log", "ab")
    p = subprocess.Popen([red, "server", "--no-auth", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env=ENV, stdout=log, stderr=log)
    for _ in range(600):
        if p.poll() is None and http(port, "SELECT 1 AS x", 5)[0] == 200: return p
        if p.poll() is not None: raise SystemExit(f"{name} stopped: " + open(log.name, errors="replace").read()[-1500:])
        time.sleep(.1)
    raise SystemExit(f"{name} does not start: " + open(log.name, errors="replace").read()[-1500:])
def primary(red): return start(red, "a", PA, "--role", "primary")
def replica(red): return start(red, "b", PB, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{PA+1}")
def end(p): p.kill(); p.wait()
def table(port, name, cols):
    s, r = http(port, f"SELECT {', '.join(cols)} FROM {name}")
    return sorted(tuple(x["values"].get(c) for c in cols) for x in r["result"]["records"]) if s == 200 else f"{s} {r}"
sure, counted, tried, stop, lock = set(), [0] * 4, [0] * 4, threading.Event(), threading.Lock()
def writer(k):
    i = 0
    while not stop.is_set():
        n = k + 4 * i; i += 1; s, _ = http(PA, f"INSERT INTO t (id, n) VALUES ({n}, {k})", 20)
        if s == 200:
            with lock: sure.add(n)
        tried[k] += 1; s, _ = http(PA, f"UPDATE c SET n = n + 1 WHERE id = {k}", 20); counted[k] += s == 200
        if s != 200: time.sleep(.05)
def same(what, wait=90):
    """Both servers hold the same rows, with every confirmed change, once."""
    a, c = table(PA, "t", ("id", "n")), table(PA, "c", ("id", "n")); t = time.time(); b = d = None
    while time.time() - t < wait:
        b, d = table(PB, "t", ("id", "n")), table(PB, "c", ("id", "n"))
        if a == b and c == d: break
        time.sleep(.5)
    ids = [x[0] for x in a]; check(f"{what}: primary has every confirmed row", sure <= set(ids), f"confirmed {len(sure)}, rows {len(ids)}, missing {sorted(sure - set(ids))[:5]}"); check(f"{what}: no row twice on the primary", len(ids) == len(set(ids)))
    check(f"{what}: every confirmed update counts once", all(counted[k] <= n <= tried[k] for k, n in c), f"confirmed {counted} rows {[n for _, n in c]} tried {tried}")
    check(f"{what}: the replica has the same", a == b and c == d, f"{time.time()-t:.0f} s, {len(a)} and {len(b) if isinstance(b, list) else b} rows, counters {c} {d}")
a, b = primary(A), replica(B)
for q in ("CREATE TABLE t (id INT PRIMARY KEY, n INT)", "CREATE TABLE c (id INT PRIMARY KEY, n INT)", "INSERT INTO c (id, n) VALUES (0, 0), (1, 0), (2, 0), (3, 0)"): s, r = http(PA, q); assert s == 200, r
ts = [threading.Thread(target=writer, args=(k,)) for k in range(4)]; [x.start() for x in ts]
time.sleep(5); end(b); time.sleep(5); b = replica(B); time.sleep(.5); end(b); time.sleep(1); b = replica(B); time.sleep(3)
end(a); a = primary(A); time.sleep(5); end(a); a = primary(A); time.sleep(3); stop.set(); [x.join() for x in ts]
same("after five kills")
end(b)
for i in range(4): s, r = http(PA, "INSERT INTO t (id, n) VALUES " + ",".join(f"({10**7 + i * 500 + j}, 9)" for j in range(500))); assert s == 200, r; sure |= {10**7 + i * 500 + j for j in range(500)}
b = replica(B); same("a replica that was away")
end(b); end(a); a, b = primary(OLD), replica(OLD); http(PA, "INSERT INTO t (id, n) VALUES (20000000, 9)"); sure.add(20000000); same("both with the old program on the same folders")
end(a); end(b); print("FAIL", bad); sys.exit(bool(bad))
