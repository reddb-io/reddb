"""more.py CLIENT NAME=PROGRAM...   Reads by key: with a login, and while one connection reads from the disk. Linux; loopback, made-up data.
Server on CPUs 1-3, client on CPU 0."""
import json, os, shutil, subprocess, sys, time, urllib.request
client = os.path.abspath(sys.argv[1]); programs = [a.split("=", 1) for a in sys.argv[2:]]
P, W, G, PW = 17300, os.path.abspath("wmore"), "/sys/fs/cgroup/reads", "made-up-Passw0rd-1"
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; BIG = 1000000
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def http(path, body=None, token=None):
    h = {"content-type": "application/json"} | ({"authorization": "Bearer " + token} if token else {})
    return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}{path}", None if body is None else json.dumps(body).encode(), h), timeout=600).read().decode()
def start(path, role, login=False, memory=None):
    os.makedirs(W, exist_ok=True)
    auth = ["--require-auth", "--vault", "--bootstrap-preset", "production", "--bootstrap-admin", "root", "--bootstrap-admin-password", PW, "--bootstrap-cert-out", W + "/cert.pem"] if login else ["--no-auth"]
    server = ["taskset", "-c", "1-3", os.path.abspath(path), "server", *auth, "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *(["--role", "primary"] if role == "primary" else [])]
    if memory:
        subprocess.run(["sudo", "sh", "-c", f"mkdir -p {G}; echo {memory} > {G}/memory.max; echo 0 > {G}/memory.swap.max"], check=True)
        server = ["bash", "-c", f'echo $$ | sudo tee {G}/cgroup.procs >/dev/null && exec "$@"', "x", *server]
    p = subprocess.Popen(server, env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}, stdout=open(W + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(1200):
        if p.poll() is not None: raise SystemExit("ended " + open(W + "/log").read()[-1500:])
        try: http("/health"); return p
        except OSError: time.sleep(.1)
    raise SystemExit("no answer " + open(W + "/log").read()[-1500:])
def load(*args, **env):
    return subprocess.Popen(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", *map(str, args)], stdout=subprocess.PIPE, text=True, env={**CLEAN, **{k: str(v) for k, v in env.items() if v}})
def setup(*args, **env):
    c = load(*args, **env)
    if c.wait(): raise SystemExit("the setup failed " + open(W + "/log").read()[-1500:])
def run(p, clients, during=None, **env):
    c = load("run", 16, 5000, clients, 8, "100,0,0", 10000000, **env)
    if c.stdout.readline() != "ON" + chr(10): raise SystemExit("client " + open(W + "/log").read()[-1500:])
    a = cpu(p.pid)
    if during: during(p.pid)
    c.stdout.readline(); b = cpu(p.pid); r = json.loads(c.stdout.read())
    if c.wait(): raise SystemExit("the client failed")
    return r, (b - a) / 8
def end(p): p.kill(); p.wait()
def logs(what):
    for d, _, fs in os.walk(W + "/logs"):
        for f in sorted(fs):
            lines = [l for l in open(os.path.join(d, f), errors="replace") if "ERROR" in l or "WARN" in l or "rror" in l]
            print("####", what, f, len(lines)); print("".join(l[:600] for l in lines[-12:]), flush=True)
def user():
    root = json.loads(http("/auth/login", {"username": "root", "password": PW}))["token"]
    http("/auth/users", {"username": "reader", "password": PW, "role": "write"}, root)
    # A new production server asks for a policy.
    everything = {"id": "all", "version": 1, "statements": [{"effect": "allow", "actions": ["select"], "resources": ["table:*", "collection:*", "column:*", "command:client:query.execute"]}]}
    for sql in (f"CREATE POLICY 'all' AS '{json.dumps(everything)}'", "ATTACH POLICY 'all' TO USER reader"): print(sql[:40], http("/query", {"query": sql}, root)[:120], file=sys.stderr)
    return root, json.loads(http("/auth/login", {"username": "reader", "password": PW}))["token"]
def profile(pid):
    time.sleep(2); subprocess.run(["sudo", "perf", "record", "-q", "-g", "-F", "997", "-p", str(pid), "-o", "cpu.data", "sleep", "4"], check=False)
print("| program | role | login | BEGIN and COMMIT | clients | per s | server CPUs | CPU us per read | p50 ms | p99 ms |\n|---|---|---|---|---|---|---|---|---|---|", flush=True)
for turn in range(4 if os.environ["PART"] == "login" else 0):
    for role in ("single", "primary"):
        for login in (False, True):
            for name, path in programs if turn % 2 == 0 else programs[::-1]:
                shutil.rmtree(W, True); p = start(path, role, login); root, token = user() if login else (None, None); setup("setup", 16, 5000, TOKEN=root)
                for tx, clients in ((0, 48), (0, 1), (1, 48)):
                    if clients == 1 and turn > 1 or tx and turn: continue
                    r, used = run(p, clients, TOKEN=token, TX=tx)
                    print(f"| {name} | {role} | {'yes' if login else 'no'} | {'yes' if tx else 'no'} | {clients} | {r['per_s']} | {used:.2f} | {used / r['per_s'] * 1e6:.1f} | {r['read']['p50']} | {r['read']['p99']} |", flush=True)
                end(p)
if os.environ["PART"] == "login": print("END"); sys.exit()
# One connection reads rows from the disk while 47 read from memory. The same folder for every program: nothing here writes.
shutil.rmtree(W, True); p = start(programs[0][1], "single"); setup("setup", 16, 5000); setup("fill", 4, BIG); http("/checkpoint", {}); p.terminate(); p.wait()
print("\nfolder MB", sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(W) for f in fs) >> 20)
def slow(limit):
    """At most this many reads per second from the disk for the server, like a disk in a network."""
    d = os.stat(W).st_dev; block = os.path.realpath(f"/sys/dev/block/{os.major(d)}:{os.minor(d)}")
    if os.path.exists(block + "/partition"): block = os.path.dirname(block)
    disk = open(block + "/dev").read().strip()
    subprocess.run(["sudo", "sh", "-c", f"echo '{disk} riops={limit}' > {G}/io.max"], check=True)
    if limit != "max" and f"riops={limit}" not in open(G + "/io.max").read(): raise SystemExit("the limit is not set")
def reads(pid): return int(next(l.split()[1] for l in open(f"/proc/{pid}/io") if l.startswith("read_bytes")))
print("| disk reads allowed per s | program | readers of the disk of 48 | memory reads per s | p50 ms | p99 ms | max ms | disk reads per s | p50 ms | p99 ms | MB read from the disk |\n|---|---|---|---|---|---|---|---|---|---|---|", flush=True)
subprocess.run(["sudo", "sh", "-c", "echo +io > /sys/fs/cgroup/cgroup.subtree_control"], check=True)
for turn in range(6):
    for limit, colds in (("max", 1), ("max", 12), ("max", 40), (1000, 4), (1000, 12)):
        for name, path in programs if turn % 2 == 0 else programs[::-1]:
            subprocess.run(["sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=True)
            p = start(path, "single", memory="700M"); slow(limit); a = reads(p.pid)
            try: r, _ = run(p, 48, COLD=BIG, COLDS=colds, WARM=8)
            except ValueError:
                print("FAILED", name, colds, "memory", http("/metrics").count(chr(10)), open(f"{G}/memory.peak").read().strip()); logs(name); end(p); slow("max"); continue
            mb = (reads(p.pid) - a) >> 20; end(p); slow("max")
            m, d = r["read"], r["cold"]; print(f"| {limit} | {name} | {colds} | {m['n'] // 8} | {m['p50']} | {m['p99']} | {m['max']} | {d['n'] // 8} | {d['p50']} | {d['p99']} | {mb} |", flush=True)
print("END")
