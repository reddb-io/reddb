# usage: startup_during_copy.py <red> <new folder> [rows=3000000] [cpu percent of server 3=50] [kills=3]      B-761
# Three cluster servers. Server 3 is down while the rows are loaded, so it must copy its ranges when it returns.
# A small "Kubernetes" asks it like the chart does: startup every 5 s, at most 30 failures, then a stop signal and, after
# 60 s, a kill. Does the copy continue at the next start, or does it begin again?
import http.client, json, os, secrets, signal, subprocess, sys, threading, time
RED, W = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]); A = sys.argv[3:]
ROWS, PERCENT, KILLS = int(A[0]) if A else 3_000_000, int(A[1]) if len(A) > 1 else 50, int(A[2]) if len(A) > 2 else 3
PATH, PERIOD, TRIES, GRACE = os.environ.get("STARTUP", "/health/startup"), 5, int(os.environ.get("TRIES", "30")), 60
os.makedirs(W); N = [(31000 + 10 * i, 31001 + 10 * i, 31002 + 10 * i) for i in range(3)]; SECRET = secrets.token_hex(32); procs = [None] * 3
def ask(port, path, sql=None, wait=300):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=wait)
    try: c.request("POST" if sql else "GET", path, json.dumps({"query": sql}) if sql else None, {"content-type": "application/json"}); r = c.getresponse(); return r.status, r.read().decode()
    except OSError as e: return 0, repr(e)
    finally: c.close()
def rows(i):
    b = ask(N[i][0], "/query", "SELECT COUNT(*) AS n FROM t")[1]
    try: return json.loads(b)["result"]["records"][0]["values"]
    except (ValueError, KeyError, IndexError): return b[:300]
def spawn(i):
    h, g, w = N[i]; env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    env.update(REDDB_BOOTSTRAP_PRESET="simple", REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID="b761", REDDB_CLUSTER_REPLICATION_FACTOR="3", REDDB_CLUSTER_COMMIT_POLICY="quorum", REDDB_CLUSTER_PEERS=",".join(f"node-{k}=grpc=http://127.0.0.1:{b};http=http://127.0.0.1:{a};redwire=127.0.0.1:{c}" for k, (a, b, c) in enumerate(N, 1)),
        REDDB_NODE_ID=f"node-{i+1}", REDDB_CLUSTER_VOTERS="node-1,node-2,node-3", REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c", REDDB_SUPERVISOR_SHARED_SECRET=SECRET)
    procs[i] = subprocess.Popen([RED, "server", "--role", "cluster-member", "--no-auth", "--path", f"{W}/node-{i}.rdb", "--http-bind", f"127.0.0.1:{h}", "--grpc-bind", f"127.0.0.1:{g}", "--wire-bind", f"127.0.0.1:{w}"], env=env, cwd=W, stdout=open(f"{W}/node-{i}.log", "ab"), stderr=subprocess.STDOUT)
    if i == 2 and PERCENT: subprocess.run(["sudo", "sh", "-c", f"echo {procs[i].pid} > /sys/fs/cgroup/slow/cgroup.procs"], check=True)
def ready(i):
    for _ in range(1200):
        if ask(N[i][0], "/health/ready", wait=5)[0] == 200: return
        time.sleep(.1)
    raise SystemExit(f"node {i+1} not ready " + open(f"{W}/node-{i}.log", errors="replace").read()[-1500:])
def state():
    s, b = ask(N[2][0], PATH, wait=3)
    try: v = json.loads(b)
    except ValueError: return s, b[:60], None
    return s, v.get("reason") or v.get("status"), v.get("cluster", {}).get("incomplete_snapshot_installs")
def stop(i):
    t = time.monotonic(); procs[i].send_signal(signal.SIGTERM)
    try: procs[i].wait(GRACE); how = "ended by itself"
    except subprocess.TimeoutExpired: procs[i].kill(); procs[i].wait(); how = "was killed"
    return f"{how} {time.monotonic() - t:.1f} s after the stop signal"
if PERCENT:
    subprocess.run(["sudo", "sh", "-c", f"echo +cpu > /sys/fs/cgroup/cgroup.subtree_control; mkdir -p /sys/fs/cgroup/slow; echo '{PERCENT * 1000} 100000' > /sys/fs/cgroup/slow/cpu.max; cat /sys/fs/cgroup/slow/cpu.max"], check=True)
verdict = "nothing"
try:
    for i in range(3): spawn(i)
    for i in range(3): ready(i)
    for q in ("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)", "INSERT INTO t (id, n, txt) VALUES (-1, 0, 'first')"): print(ask(N[0][0], "/query", q)[0], q)
    time.sleep(3); print("server 3", stop(2)); begun = time.monotonic(); errors = []
    def load(k):
        for s in range(k * 500, ROWS, 4 * 500):
            q = "INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({x}, {x % 50}, '{x:0200d}')" for x in range(s, min(s + 500, ROWS)))
            for _ in range(20):
                r = ask(N[k % 2][0], "/query", q)
                if r[0] == 200: break
                time.sleep(.5)
            else: errors.append(r[1][:200])
    T = [threading.Thread(target=load, args=(k,)) for k in range(4)]; [t.start() for t in T]; [t.join() for t in T]
    print(f"{ROWS} rows loaded in {time.monotonic() - begun:.0f} s, {len(errors)} errors {errors[:1]}, count {rows(0)}", flush=True)
    whole = time.monotonic()
    for attempt in range(1, KILLS + 2):
        spawn(2); begun = time.monotonic(); failures, lines, limit = 0, [], attempt <= KILLS
        while True:
            time.sleep(PERIOD); s, why, left = state(); lines.append(f"{time.monotonic() - begun:.0f}s:{s}:{left}")
            if s == 200 or procs[2].poll() is not None: break
            failures += 1
            if limit and failures >= TRIES: break
            if time.monotonic() - whole > 5400: break
        took = time.monotonic() - begun; print(f"START {attempt} ({'like Kubernetes' if limit else 'nobody kills it'}), seconds:answer:copies left  " + " ".join(lines[::max(1, len(lines) // 40)]) + f" last {lines[-1]} {why}", flush=True)
        if s == 200: verdict = f"start {attempt} is accepted after {took:.0f} s, {time.monotonic() - whole:.0f} s after the first start"; break
        if procs[2].poll() is not None: verdict = f"server 3 stopped by itself: {procs[2].returncode}"; break
        if time.monotonic() - whole > 5400: verdict = "still not finished after 90 minutes"; break
        print("   failed", failures, "times, so it's stopped: it", stop(2), flush=True)
    print("RESULT", verdict)
    print("\n".join(l[:260] for l in open(f"{W}/node-2.log", errors="replace").read().splitlines() if "reset range rows" in l or "position recovered" in l or "snapshot install" in l or "certified" in l)[-9000:])
    print("rows on server 3:", rows(2))
finally:
    for p in procs:
        if p and p.poll() is None: p.kill(); p.wait()
