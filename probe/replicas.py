"""replicas.py CLIENT DIR TURNS NAME=PROGRAM...   One-row UPDATEs on a primary with no replica, one that follows and one that stands still.
Linux; loopback, made-up data, 16 tables of 5,000 rows, no login. Client on CPU 0, primary on 1-2, replica on 3."""
import json, os, shutil, signal, statistics, subprocess, sys, time, urllib.request
client, W, turns = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3]); programs = [a.split("=", 1) for a in sys.argv[4:]]
P, R, T, SECONDS = 17300, 17310, 16, 8; CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def start(path, port, cpus, *extra):
    d = f"{W}/{port}"; os.makedirs(d)
    p = subprocess.Popen(["taskset", "-c", cpus, os.path.abspath(path), "server", "--no-auth", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}, stdout=open(d + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        if p.poll() is not None: raise SystemExit("ended " + open(d + "/log").read()[-900:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5).read(); return p
        except OSError: time.sleep(.1)
    raise SystemExit("no start " + open(d + "/log").read()[-900:])
def ask(port, sql): return json.loads(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"}), timeout=60).read())["result"]["records"][0]["values"]
def totals(port):
    try: return [ask(port, f"SELECT COUNT(*) AS c, SUM(amount) AS s FROM t{t}") for t in range(T)]
    except OSError as e: return repr(e)
def same(seconds=90):
    want, begin = totals(P), time.time()
    while totals(R) != want:
        if time.time() - begin > seconds: raise SystemExit("the replica differs")
        time.sleep(.2)
    return time.time() - begin
def disk():
    """What one small write to this disk takes just before the turn: median and slowest 1% in ms."""
    f = os.open(W + "/probe", os.O_CREAT | os.O_WRONLY); out = []
    for _ in range(300): t = time.perf_counter(); os.pwrite(f, b"x" * 4096, 0); os.fdatasync(f); out.append((time.perf_counter() - t) * 1e3)
    os.close(f); out.sort(); return f"{out[150]:.2f}/{out[297]:.1f}"
def run(path, case, clients):
    shutil.rmtree(W, True); os.makedirs(W); before = disk(); replica = None
    p = start(path, P, "1-2", "--role", "primary")
    try:
        subprocess.run([client, f"127.0.0.1:{P+2}", "setup", str(T), "5000"], check=True)
        if case != "none": replica = start(path, R, "3", "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}"); same()
        if case == "still": replica.send_signal(signal.SIGSTOP)
        c = subprocess.Popen(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "run", str(T), "5000", str(clients), str(SECONDS), "0,100,0", "10000000"], stdout=subprocess.PIPE, text=True)
        if c.stdout.readline() != "ON\n": raise SystemExit("client " + open(f"{W}/{P}/log").read()[-900:])
        a = cpu(p.pid); c.stdout.readline(); used = (cpu(p.pid) - a) / SECONDS; r = json.loads(c.stdout.read())
        if c.wait(): raise SystemExit("the client failed")
        if case == "still": replica.send_signal(signal.SIGCONT)
        behind = same() if replica else 0; return r, used, behind, before
    finally:
        for x in (p, replica):
            if x: x.kill(); x.wait()
print("| turn | replica | clients | program | per s | server CPUs | CPU us per UPDATE | p50 / p99 / longest ms | replica equal after s | disk p50/p99 ms |\n" + "|---" * 10 + "|", flush=True); got = {}
for turn in range(turns):
    for case in ("none", "still", "following"):
        for clients in (48, 6, 1):
            for name, path in programs[:: 1 if turn % 2 == 0 else -1]:
                r, used, behind, before = run(path, case, clients); u = r["update"]
                print(f"| {turn} | {case} | {clients} | {name} | {r['per_s']} | {used:.2f} | {used / r['per_s'] * 1e6:.1f} | {u['p50']} / {u['p99']} / {u.get('max')} | {behind:.1f} | {before} |", flush=True)
                got.setdefault((case, clients, name), []).append((r["per_s"], used / r["per_s"] * 1e6, u["p50"], u["p99"], u.get("max") or 0))
print("\n| replica | clients | program | UPDATEs per s | CPU us | p50 | p99 | longest |\n" + "|---" * 8 + "|")
for (case, clients, name), v in sorted(got.items()): print(f"| {case} | {clients} | {name} | " + " | ".join(f"{statistics.median(x):.2f}" for x in zip(*v)) + " |")
print("END")
