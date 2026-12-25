"""reads.py CLIENT NAME=PROGRAM...   Reads by key and the mixed load on a primary without replicas, before and after. Linux; loopback, made-up data.
Server on CPUs 1-3, client on CPU 0. At the end: where the server's time goes during the reads."""
import json, os, shutil, subprocess, sys, time, urllib.request
client = os.path.abspath(sys.argv[1]); programs = [a.split("=", 1) for a in sys.argv[2:]]
P, W = 17300, os.path.abspath("wreads"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def run(path, role, clients, mix, seconds=8, during=None):
    shutil.rmtree(W, True); os.makedirs(W)
    p = subprocess.Popen(["taskset", "-c", "1-3", os.path.abspath(path), "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *(["--role", "primary"] if role == "primary" else [])],
        env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}, stdout=open(W + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        if p.poll() is not None: raise SystemExit("ended " + open(W + "/log").read()[-900:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    subprocess.run([client, f"127.0.0.1:{P+2}", "setup", "16", "5000"], check=True)
    c = subprocess.Popen(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "run", "16", "5000", str(clients), str(seconds), mix, "10000000"], stdout=subprocess.PIPE, text=True)
    if c.stdout.readline() != "ON" + chr(10): raise SystemExit("client " + open(W + "/log").read()[-900:])
    a = cpu(p.pid)
    if during: during(p.pid)
    c.stdout.readline(); b = cpu(p.pid); r = json.loads(c.stdout.read())
    if c.wait(): raise SystemExit("the client failed")
    p.kill(); p.wait(); return r, (b - a) / seconds
print("| program | role | mix | clients | per s | server CPUs | CPU us per statement | read p50/p99 | update p50/p99 | insert p50/p99 |\n|---|---|---|---|---|---|---|---|---|---|", flush=True)
for turn in range(3):
    for role in ("primary", "single"):
        for what, mix in (("reads", "100,0,0"), ("mix", "75,15,10")):
            for clients in (48, 1):
                for name, path in programs if turn % 2 == 0 else programs[::-1]:
                    r, used = run(path, role, clients, mix); show = lambda k: f"{r[k]['p50']}/{r[k]['p99']}"
                    print(f"| {name} | {role} | {what} | {clients} | {r['per_s']} | {used:.2f} | {used / r['per_s'] * 1e6:.1f} | {show('read')} | {show('update')} | {show('insert')} |", flush=True)
for name, path in programs:
    for role in ("primary", "single"):
        def during(pid): time.sleep(2); subprocess.run(["sudo", "perf", "record", "-q", "-g", "-F", "997", "-p", str(pid), "-o", "cpu.data", "sleep", "4"], check=False)
        r, _ = run(path, role, 48, "100,0,0", 10, during); print("\n####", name, role, r["per_s"], flush=True)
        for more in (["--no-children", "-g", "none", "--percent-limit", "0.7"], ["--children", "-g", "none", "--percent-limit", "3"]):
            t = subprocess.run(["sudo", "perf", "report", "-i", "cpu.data", "--stdio", "--no-inline", "-F", "overhead,sym" if "--no-children" in more else "overhead_children,overhead,sym", *more], capture_output=True, text=True, errors="replace").stdout
            print("\n".join(l[:170] for l in t.splitlines() if l.strip() and not l.startswith("#"))[:9000], "\n--", flush=True)
# What one single request waits for: every sleep of the server's threads, by the code that sleeps.
for name, path in programs:
    for role in ("primary", "single"):
        for what, mix in (("reads", "100,0,0"), ("writes", "0,60,40")):
            sys.argv = ["b891.py", path, client, "1"]; sys.modules.pop("b891", None); import b891
            b891.CASES = [("one", "1-3", 1, mix, {}, ["--role", "primary"] if role == "primary" else [])]
            print("\n#### sleeps, 1 client:", name, role, what, flush=True); b891.off_cpu("one")
print("END")
