"""reads.py CLIENT NAME=PROGRAM...   What a write costs on a primary without replicas, beside a single server. Linux; loopback, made-up data.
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
import collections, re
print("| program | role | mix | clients | per s | server CPUs | CPU us per statement | read p50/p99 | update p50/p99 | insert p50/p99 |\n|---|---|---|---|---|---|---|---|---|---|", flush=True)
CASES = (("writes", "0,60,40"), ("mix", "75,15,10"), ("updates", "0,100,0"), ("inserts", "0,0,100"))
for turn in range(2):
    for what, mix in CASES:
        for clients in (48, 1):
            for role in ("primary", "single")[:: 1 if turn == 0 else -1]:
                for name, path in programs:
                    r, used = run(path, role, clients, mix); show = lambda k: f"{r[k]['p50']}/{r[k]['p99']}"
                    print(f"| {name} | {role} | {what} | {clients} | {r['per_s']} | {used:.2f} | {used / r['per_s'] * 1e6:.1f} | {show('read')} | {show('update')} | {show('insert')} |", flush=True)
EVENTS = ("fdatasync", "fsync", "pwrite64", "pwritev", "write", "sendto", "futex", "sched_yield", "openat")
for name, path in programs:
    for what, mix in CASES[:2]:
        for clients in (48, 1):
            for role in ("primary", "single"):
                found = {}
                def during(pid):
                    time.sleep(1.5)
                    found["calls"] = subprocess.run(["sudo", "perf", "stat", "-x", ";", "-e", ",".join("syscalls:sys_enter_" + e for e in EVENTS) + ",context-switches", "-p", str(pid), "sleep", "2"], capture_output=True, text=True).stderr
                    found["times"] = subprocess.run(["sudo", "perf", "trace", "-s", "-p", str(pid), "--", "sleep", "1.5"], capture_output=True, text=True, errors="replace").stderr
                    subprocess.run(["sudo", "perf", "record", "-q", "-g", "-F", "1997", "-p", str(pid), "-o", "cpu.data", "sleep", "3"], check=False)
                r, used = run(path, role, clients, mix, 12, during); print("\n####", name, role, what, clients, r["per_s"], f"{used / r['per_s'] * 1e6:.1f} us", flush=True)
                for l in found["calls"].splitlines():
                    f = l.split(";")
                    if len(f) > 3 and f[0].replace(".", "").isdigit(): print(f"  {f[2].split('_')[-1] if 'enter' in f[2] else f[2]:18} {float(f[0]) / 2:10.0f} per s {float(f[0]) / 2 / r['per_s']:8.3f} per statement")
                calls = collections.defaultdict(lambda: [0, 0.0])
                for l in found["times"].splitlines():
                    m = re.match(r"\s+(\w+)\s+(\d+)\s+(?:(\d+)\s+)?([\d.]+)\s+[\d.]+\s+([\d.]+)\s", l)
                    if m: calls[m[1]][0] += int(m[2]); calls[m[1]][1] += float(m[4])
                for k, (n, ms) in sorted(calls.items(), key=lambda x: -x[1][1])[:12]: print(f"  {k:18} {n:8} calls {ms / max(n, 1) * 1000:9.1f} us each {ms:9.0f} ms in 1.5 s")
                for more in (["--no-children", "-g", "none", "--percent-limit", "0.8"], ["--children", "-g", "none", "--percent-limit", "1.5"]):
                    x = subprocess.run(["sudo", "perf", "report", "-i", "cpu.data", "--stdio", "--no-inline", "-F", "overhead,sym" if "--no-children" in more else "overhead_children,overhead,sym", *more], capture_output=True, text=True, errors="replace").stdout
                    print("\n".join(l[:200] for l in x.splitlines() if l.strip() and not l.startswith("#"))[:12000], "\n--", flush=True)
print("END")
