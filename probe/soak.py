"""soak.py CLIENT PROGRAM MINUTES    B-918: does a memory counter drift after hours of load?  Linux; loopback, made-up data.
48 clients in slices of five minutes, 512 MB budget. After each slice the server is idle for ten seconds and every pool is read."""
import json, os, re, shutil, subprocess, sys, time, urllib.request
client, program, minutes = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
P, W = 17300, os.path.abspath("wsoak"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def http(path, body=None): return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"}), timeout=600).read().decode()
def rss(pid): return [int(l.split()[1]) >> 10 for l in open(f"/proc/{pid}/status") if l.startswith(("VmHWM", "VmRSS"))]
shutil.rmtree(W, True); os.makedirs(W); log = open(W + "/log", "ab")
p = subprocess.Popen(["taskset", "-c", "1-3", program, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env={**CLEAN, "REDDB_MEMORY_BUDGET": str(512 << 20)}, stdout=log, stderr=log)
for _ in range(600):
    try: http("/health"); break
    except OSError: time.sleep(.1)
def pools():
    text = http("/metrics"); one = lambda n: int(float(re.search(rf"^{n}(?:{{[^}}]*}})? ([0-9.e+]+)$", text, re.M)[1]))
    used = {m[1]: int(float(m[2])) for m in re.finditer(r'^reddb_resource_memory_pool_used_bytes\{[^}]*pool="([^"]+)"[^}]*\} ([0-9.e+]+)$', text, re.M)}
    denied = sum(int(float(x)) for x in re.findall(r"^reddb_resource_memory_admissions_denied_total(?:\{[^}]*\})? ([0-9.e+]+)$", text, re.M))
    return dict(used_mb=one("reddb_resource_memory_used_bytes") >> 20, most_mb=one("reddb_resource_memory_high_water_bytes") >> 20, denied=denied, pools={k: v for k, v in used.items() if v})
subprocess.run(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "setup", "16", "5000"], check=True, env=CLEAN)
time.sleep(5); print("START", rss(p.pid), json.dumps(pools()), flush=True)
begin, first, n = time.time(), 10000000, 0
while time.time() - begin < minutes * 60:
    c = subprocess.run(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "run", "16", "5000", "48", "290", "75,15,10", str(first)], stdout=subprocess.PIPE, text=True, env=CLEAN, check=True)
    r = json.loads(c.stdout.split("OFF\n")[1]); first = r["next"] + 100; n += 1; most = 0
    http("/checkpoint", {}); time.sleep(10); http("/query", {"query": "SELECT 1"}); print("SLICE", n, "per s", r["per_s"], "refused", r["refused"], "update p99", r["update"]["p99"], "max", r["update"]["max"], "MiB most, now", rss(p.pid), json.dumps(pools()), flush=True)
    if p.poll() is not None: raise SystemExit("THE SERVER ENDED " + open(W + "/log").read()[-1500:])
p.kill(); p.wait(); print("END")
