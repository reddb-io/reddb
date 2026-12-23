"""B-516 on a primary: stop it, start the same folder once without replication, checkpoint until the old versions are gone, start it as a primary again.
usage: wayout.py <red> <nowrite|write|replicastopped> ; uses only local ports."""
import hashlib, json, os, shutil, signal, subprocess, sys, threading, time, urllib.error, urllib.request
RED, MODE, P, R = os.path.abspath(sys.argv[1]), sys.argv[2], 55796, 55816
W = os.path.abspath("wayout-" + MODE); shutil.rmtree(W, True); os.makedirs(W)
ENV = {**{k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}, "REDDB_GRPC_MAX_MESSAGE_BYTES": str(256 << 20)}
def http(port, path, body=None, timeout=120):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except Exception as e: return 0, repr(e)
def start(name, port, *extra):
    if http(port, "/health", timeout=3)[0]: raise SystemExit(f"port {port} is taken")
    d = os.path.join(W, name); os.makedirs(d, exist_ok=True); log = open(os.path.join(W, name + ".log"), "ab")
    log.write(f"\n##### start {name} {extra}\n".encode()); log.flush()
    t = time.monotonic()
    p = subprocess.Popen([RED, "server", "--path", os.path.join(d, "data.rdb"), "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", "--workers", "4", *extra], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: print("  !! server stopped", name, p.returncode, open(log.name, errors="replace").read()[-1500:]); return None
        if http(port, "/health", timeout=5)[0]: print(f"  started {name} {extra} in {time.monotonic()-t:.1f} s"); return p
        time.sleep(.25)
    p.kill(); print("  !! no answer", name); return None
def stop(p):
    p.send_signal(signal.SIGTERM); p.wait(120); print("  stopped, exit", p.returncode)
n = 0
def q(port, s):
    global n
    n += 1; return http(port, "/query", {"query": f"{s} -- c{n}"})
def must(port, s):
    a, b = q(port, s)
    if a != 200: raise SystemExit(f"{s[:80]}: {a} {b[:400]}")
    return json.loads(b)["result"]["records"]
def phys(port):
    try: return {x["values"]["name"]: x["values"]["entities"] for x in must(port, "SHOW COLLECTIONS") if x["values"].get("name") in ("big", "small")}
    except SystemExit as e: return str(e)[:200]
def state(port):
    out = {}
    for t in ("big", "small"):
        a, b = q(port, f"SELECT id, n FROM {t} ORDER BY id LIMIT 100000")
        if a != 200: out[t] = (a, b[:150]); continue
        rows = [(r["values"]["id"], r["values"]["n"]) for r in json.loads(b)["result"]["records"]]
        out[t] = (len(rows), sum(x[1] for x in rows), hashlib.sha256(repr(rows).encode()).hexdigest()[:10])
    return out
def follow(limit=120):
    t = time.monotonic(); a = state(P)
    while time.monotonic() - t < limit:
        b = state(R)
        if a == b: print(f"  replica has the same rows after {time.monotonic()-t:.1f} s", a); return True
        time.sleep(1)
    print("  !! REPLICA DIFFERS after", limit, "s\n     primary", a, "\n     replica", b); return False
def tail(name, k=12):
    ls = [l for l in open(os.path.join(W, name + ".log"), errors="replace").read().splitlines() if any(w in l.lower() for w in ("warn", "error", "rebootstrap", "bootstrap", "diverg", "timeline", "gap", "refus"))]
    print("  log of", name, *[l[:330] for l in ls[-k:]], sep="\n     ")
def updates(port, rounds):
    for r in range(rounds):
        for s in range(0, 12000, 1000): must(port, f"UPDATE big SET n = n + 1 WHERE id >= {s} AND id < {s+1000}")
    for r in range(rounds):
        for s in range(0, 2000, 1000): must(port, f"UPDATE small SET n = n + 1 WHERE id >= {s} AND id < {s+1000}")
REP = ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
print("MODE", MODE); a = start("primary", P, "--role", "primary"); b = start("replica", R, *REP)
for t, c in (("big", 12000), ("small", 2000)):
    must(P, f"CREATE TABLE {t} (id INT, n INT)")
    for s in range(0, c, 1000): must(P, f"INSERT INTO {t} (id, n) VALUES " + ",".join(f"({i}, 0)" for i in range(s, s + 1000)))
updates(P, 3); print("before: stored rows on the primary", phys(P)); synced = follow(900); print("  IN SYNC BEFORE THE STOP", synced); print("  stored rows on the replica", phys(R))
if MODE == "replicastopped": stop(b)
stop(a); a = start("primary", P)
print("without replication:", phys(P)); t = time.monotonic(); c = 0; want = {"big": 12000, "small": 2000}
while phys(P) != want and time.monotonic() - t < 600:
    x = http(P, "/checkpoint", {}); c += 1
    if x[0] != 200: print("  checkpoint", x[0], x[1][:200])
    time.sleep(1)
print(f"  after {c} checkpoints, {time.monotonic()-t:.0f} s:", phys(P), "ALL GONE" if phys(P) == want else "!! NOT GONE", state(P))
if MODE == "write": must(P, "INSERT INTO small (id, n) VALUES (900001, 7)"); must(P, "UPDATE big SET n = n + 5 WHERE id = 17"); print("  wrote two rows without replication")
stop(a); a = start("primary", P, "--role", "primary"); print("primary again:", phys(P))
if MODE == "replicastopped": b = start("replica", R, *REP)
print("before new writes:"); follow(60)
must(P, "INSERT INTO small (id, n) VALUES (900002, 9)"); must(P, "UPDATE big SET n = n + 1 WHERE id < 3000"); must(P, "DELETE FROM small WHERE id = 4")
print("after new writes:"); ok = follow(400); print("  replica alive", b.poll() is None, "stored rows on the replica", phys(R)); tail("replica"); tail("primary", 6)
if not ok:
    print("replica started again:"); stop(b); b = start("replica", R, *REP); ok = b and follow(300)
if not ok:
    print("replica built again in an empty folder:")
    if b: stop(b)
    b = start("replica2", R, *REP); ok = b and follow(120); tail("replica2")
print("END", MODE, "ok" if ok else "FAILED")
for p in (a, b):
    if p: p.terminate()
