# usage: cluster_updates.py <red> <new folder> [rows=20000] [seconds=30]      B-749, three servers, three copies
# Updates, inserts and deletes through all three servers, one server killed on the way. Then every server's own files are
# opened as a single server: each must have exactly the same rows.
import http.client, json, os, random, secrets, subprocess, sys, threading, time
RED, W = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]); ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 20000; SECONDS = float(sys.argv[4]) if len(sys.argv) > 4 else 30
os.makedirs(W); N = [(30000 + 10 * i, 30001 + 10 * i, 30002 + 10 * i) for i in range(3)]; SECRET = secrets.token_hex(32); procs = [None] * 3; bad = 0; L = threading.local()
def ask(port, path, sql=None):
    c = L.__dict__.get(port) or http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    try:
        c.request("POST" if sql else "GET", path, json.dumps({"query": sql}) if sql else None, {"content-type": "application/json"}); r = c.getresponse(); b = r.read().decode(); L.__dict__[port] = c
        return r.status, b
    except Exception as e: L.__dict__.pop(port, None); c.close(); return 0, repr(e)
def rows(port, q): s, b = ask(port, "/query", q); return [tuple(r["values"].values()) for r in json.loads(b)["result"]["records"]] if s == 200 else f"{s} {b[:200]}"
def start(i, cluster=True):
    h, g, w = N[i]; env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_BOOTSTRAP_PRESET="simple")
    cmd = [RED, "server", "--role", "cluster-member" if cluster else "standalone", "--no-auth", "--path", f"{W}/node-{i}.rdb", "--http-bind", f"127.0.0.1:{h}", "--grpc-bind", f"127.0.0.1:{g}", "--wire-bind", f"127.0.0.1:{w}"]
    if cluster: env.update(REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID="b749", REDDB_CLUSTER_REPLICATION_FACTOR="3", REDDB_CLUSTER_COMMIT_POLICY="quorum", REDDB_CLUSTER_RANGES_PER_COLLECTION="12", REDDB_CLUSTER_PEERS=",".join(f"node-{k}=grpc=http://127.0.0.1:{b};http=http://127.0.0.1:{a};redwire=127.0.0.1:{c}" for k, (a, b, c) in enumerate(N, 1)),
        REDDB_NODE_ID=f"node-{i+1}", REDDB_CLUSTER_VOTERS="node-1,node-2,node-3", REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c", REDDB_SUPERVISOR_SHARED_SECRET=SECRET)
    else: cmd += ["--storage-preset", "cluster"]
    procs[i] = subprocess.Popen(cmd, env=env, cwd=W, stdout=open(f"{W}/node-{i}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(1200):
        if ask(N[i][0], "/health/ready")[0] == 200:
            if not cluster: return
            s, b = ask(N[i][0], "/cluster/topology"); v = json.loads(b) if s == 200 else {}
            if v.get("admitted") and v.get("lease_valid"): return
        if procs[i].poll() is not None: break
        time.sleep(.1)
    raise SystemExit(f"node {i+1} not ready " + open(f"{W}/node-{i}.log", errors="replace").read()[-1500:])
def cpu(i): f = open(f"/proc/{procs[i].pid}/stat").read().rsplit(") ", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def load(seconds, seed):
    end = time.monotonic() + seconds; done = []; errors = []
    def client(k):
        r = random.Random(seed * 100 + k); n = 0; new = seed * 10_000_000 + k * 1_000_000
        while time.monotonic() < end:
            x, i = r.random(), r.randrange(ROWS)
            if x < .8: q = f"UPDATE t SET n = {r.randrange(50)}, txt = 'u{r.randrange(10**6)}' WHERE id = {i}"
            elif x < .9: new += 1; q = f"INSERT INTO t (id, n, txt) VALUES ({new}, 5, 'new')"
            else: q = f"DELETE FROM t WHERE id = {i}"
            s, b = ask(N[(k + n) % 3][0], "/query", q); n += s == 200
            if s != 200: errors.append(f"{s} {b[:120]}"); time.sleep(.05)
        done.append(n)
    T = [threading.Thread(target=client, args=(k,)) for k in range(8)]; [t.start() for t in T]; return T, done, errors
try:
    T = [threading.Thread(target=start, args=(i,)) for i in range(3)]; [t.start() for t in T]; [t.join() for t in T]
    print(ask(N[0][0], "/query", "CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)"))
    for s in range(0, ROWS, 500):
        r = ask(N[0][0], "/query", "INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i}, {i % 50}, 'start')" for i in range(s, s + 500)))
        if r[0] != 200: print("load", r[0], r[1][:200])
    c = [cpu(i) for i in range(3)]; T, done, errors = load(SECONDS, 1); [t.join() for t in T]
    print(f"SPEED {ROWS} rows, 8 clients: {sum(done) / SECONDS:.0f} changes/s, CPU per change {[round((cpu(i) - c[i]) / max(sum(done), 1) * 1e6) for i in range(3)]} us, {len(errors)} errors {errors[:2]}", flush=True)
    T, done, errors = load(SECONDS, 2); time.sleep(SECONDS / 3); procs[2].kill(); procs[2].wait(); time.sleep(3); begun = time.monotonic(); start(2); print(f"node 3 back after {time.monotonic() - begun:.1f} s"); [t.join() for t in T]
    print(f"with a kill of node 3: {sum(done) / SECONDS:.0f} changes/s, {len(errors)} errors {errors[:2]}", flush=True)
    q = "SELECT id, n, txt FROM t"; begun = time.monotonic()
    while time.monotonic() - begun < 300:
        a = [rows(N[i][0], q) for i in range(3)]
        if all(isinstance(x, list) for x in a) and sorted(a[0]) == sorted(a[1]) == sorted(a[2]): break
        time.sleep(1)
    good = isinstance(a[0], list); bad += not good; print("PASS" if good else "FAIL", "answers of the three servers", [len(x) if isinstance(x, list) else x for x in a], f"after {time.monotonic() - begun:.1f} s", flush=True)
    time.sleep(20); a = sorted(a[0])
    for p in procs: p.kill(); p.wait()
    for i in range(3):
        start(i, False); b = rows(N[i][0], q); b = sorted(b) if isinstance(b, list) else b; good = a == b and len(a) > 0; bad += not good
        print("PASS" if good else "FAIL", f"own files of server {i+1}: {len(b) if isinstance(b, list) else b} rows", "" if good or not isinstance(b, list) else f"only cluster {list(set(a) - set(b))[:3]} only here {list(set(b) - set(a))[:3]}", flush=True)
        procs[i].kill(); procs[i].wait()
finally:
    for p in procs:
        if p: p.kill(); p.wait()
print("RESULT", "PASS" if not bad else f"{bad} FAIL"); sys.exit(bool(bad))
