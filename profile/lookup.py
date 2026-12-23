"""Key/value commands with the program before and after a change.
usage: lookup.py <before> <after> <empty folder> <port> [rounds]     (Linux, own test data, loopback only)
CPUS=1,2,4  server processors (from 0 up); CLIENT=6,7  processors of this script; KEYS=100000 keys on disk; ONLY=batch,get,...
`disk`: KEYS keys and counters, POST /checkpoint, the server started again. `memory`: a new server with 5,000 of them.
COPIES=1: instead of times, the 16 KB pages and all bytes copied per key (needs bpftrace, sudo and programs with symbols).
Each round starts both programs on copies of the same folder, in turns. Shows the middle of the rounds."""
import json, os, random, re, shutil, socket, statistics, struct, subprocess, sys, time, urllib.request
from struct import pack, unpack
before, after, work, port = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]); rounds = int(sys.argv[5]) if len(sys.argv) > 5 else 5
CPUS = [int(c) for c in os.environ.get("CPUS", "1,2,4").split(",")]; KEYS = int(os.environ.get("KEYS", "100000")); random.seed(686)
KINDS = os.environ.get("ONLY", "batch,overwrite,get,missing,put,new,incr").split(",")
os.sched_setaffinity(0, {int(c) for c in os.environ.get("CLIENT", "6,7").split(",")}); os.makedirs(work, exist_ok=True); assert not os.listdir(work), "the folder must be empty"
value = lambda i: f"{i * 2654435761 % 2**32:08x}" * 32
class Server:
    def __init__(self, red, folder, cpus):
        self.p = subprocess.Popen(["taskset", "-c", f"0-{cpus - 1}", red, "server", "--role", "standalone", "--no-auth", "--http", "--path", folder + "/reddb.rdb", "--http-bind", f"127.0.0.1:{port}", "--wire-bind", f"127.0.0.1:{port + 1}"],
            stdout=open(work + "/server.log", "ab"), stderr=subprocess.STDOUT, env=dict(os.environ, REDDB_DURABILITY="async_window(1000)", REDDB_VAULT="false", REDDB_REQUIRE_AUTH="false", REDDB_AUTH="false"))
        for _ in range(300):
            assert self.p.poll() is None, "the server stopped"
            try: urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5).read(); break
            except OSError: time.sleep(.1)
        s = self.s = socket.create_connection(("127.0.0.1", port + 1), 120); s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.n = 0
        s.sendall(bytes([0xFE, 1])); assert self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "lookup"}).encode())[0] == 0x11; assert self.send(0x13, b"{}")[0] == 0x14
    def exact(self, k):
        b = b""
        while len(b) < k: x = self.s.recv(k - len(b)); assert x, "closed"; b += x
        return b
    def send(self, kind, body):
        self.n += 1; self.s.sendall(pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body); size, k, _, _, _ = unpack("<IBBHQ", self.exact(16)); return k, self.exact(size - 16)
    def q(self, sql):
        b = sql.encode(); k, r = self.send(0x28, pack("<I", len(b)) + b + pack("<I", 0)); assert k == 2 and b'"error"' not in r[:200], (sql[:80], r[:300]); return r
    def cpu(self): f = open(f"/proc/{self.p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
    def checkpoint(self): urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/checkpoint", b"{}", {"content-type": "application/json"}), timeout=120).read()
    def stop(self): self.s.close(); self.p.kill(); self.p.wait()
def fill(s, n):
    s.q("CREATE KV IF NOT EXISTS pairs")
    for b in range(0, n, 100): s.q("INSERT INTO pairs KV (key, value) VALUES " + ",".join(f"('k{i:07d}','{value(i)}')" for i in range(b, b + 100)))
    for i in range(1000): s.q(f"KV INCR pairs.c{i:07d}")
def statements(kind, n, r):
    some = lambda count: [r.randrange(n) for _ in range(count)]
    rows = lambda keys: "INSERT INTO pairs KV (key, value) VALUES " + ",".join(f"('{k}','{value(j)}')" for j, k in enumerate(keys))
    if kind in ("batch", "overwrite"):
        tag = f"n{r.randrange(10**9)}_"; groups = [[f"{tag}{b * 100 + i:07d}" for i in range(100)] if kind == "batch" else [f"k{i:07d}" for i in r.sample(range(n), 100)] for b in range(BATCHES)]
        return [x for g in groups for x in ("BEGIN", rows(g), "COMMIT")], BATCHES * 100
    if kind == "get": return [f"KV GET pairs.k{i:07d}" for i in some(5000)], 5000
    if kind == "missing": return [f"KV GET pairs.absent{i:07d}" for i in some(5000)], 5000
    if kind == "put": return [f"KV PUT pairs.k{i:07d} = '{value(i + 1)}'" for i in some(3000)], 3000
    if kind == "new": t = r.randrange(10**9); return [f"KV PUT pairs.p{t}_{i} = '{value(i)}'" for i in range(3000)], 3000
    if kind == "incr": return [f"KV INCR pairs.c{r.randrange(1000):07d}" for _ in range(3000)], 3000
BATCHES = int(os.environ.get("BATCHES", "200"))
folders = {}
for state, n in (("disk", KEYS), ("memory", 5000)):
    os.makedirs(f"{work}/{state}"); s = Server(before, f"{work}/{state}", 4); fill(s, n)
    if state == "disk": s.checkpoint()
    time.sleep(1.5); s.stop(); folders[state] = n
print(f"{KEYS} keys on disk / 5000 in memory, {BATCHES} batches of 100, {rounds} rounds; microseconds per key: passed (processor time of the server)")
print(f"{'':9}{'CPUs':>5} {'command':10} {'before':>17} {'after':>17}   after/before: passed, processor")
WAYS = {}
def where(red):
    """address of memcpy in a program with symbols; its symbol has no size, which bpftrace may refuse"""
    b = open(red, "rb").read(); base = unpack("<Q", b[40:48])[0]; S = [struct.unpack_from("<IIQQQQIIQQ", b, base + 64 * i) for i in range(unpack("<H", b[60:62])[0])]
    for t in S:
        if t[1] != 2: continue
        names = b[S[t[6]][4]:S[t[6]][4] + S[t[6]][5]]
        for i in range(t[5] // 24):
            name, info, _, _, at, _ = struct.unpack_from("<IBBHQQ", b, t[4] + 24 * i)
            if at and names[name:name + 7] == b"memcpy" + bytes(1): return hex(at)
def count(target, pid, run, flags=()):
    probe = f'uprobe:{target} /pid == {pid}/ {{ @bytes = sum(arg2); }} uprobe:{target} /pid == {pid} && arg2 >= 16000/ {{ @pages = count(); }} BEGIN {{ printf("ready\\n"); }}'
    log = open(work + "/bpftrace.txt", "w+"); p = subprocess.Popen(["sudo", "bpftrace", *flags, "-e", probe], stdout=log, stderr=subprocess.STDOUT)
    for _ in range(200):
        if "ready" in open(log.name).read() or p.poll() is not None: break
        time.sleep(.1)
    time.sleep(1); run(); subprocess.run(["sudo", "pkill", "-INT", "-x", "bpftrace"]); p.wait(); out = open(log.name).read()
    return [int((re.search(rf"@{name}: (\d+)", out) or [0, 0])[1]) for name in ("pages", "bytes")], out
def copied(red, pid, run):
    if red not in WAYS:
        test = lambda: [Q[0](f"KV GET pairs.k{i:07d}") for i in range(200)]; at = where(red)
        for way in ((f"{red}:{at}", ("--unsafe",)), (f"{red}:{at}", ()), (f"{red}:memcpy", ("--unsafe",)), (f"{red}:memcpy", ())):
            got, out = count(way[0], pid, test, way[1])
            if got[1]: WAYS[red] = way; print("counted at", way, got, flush=True); break
            print("not counted at", way, out[:400].replace(chr(10), " | "), flush=True)
        else: raise SystemExit("NOT RUN: nothing can be counted")
    return count(WAYS[red][0], pid, run, WAYS[red][1])[0]
Q = [None]
if os.environ.get("COPIES"):
    print(f"{'':9}{'command':10} {'before: pages, bytes':>24} {'after: pages, bytes':>24}   copied per key")
    for state, n in folders.items():
        got = {}
        for name, red in (("before", before), ("after", after)):
            copy = f"{work}/run"; shutil.rmtree(copy, ignore_errors=True); shutil.copytree(f"{work}/{state}", copy); s = Server(red, copy, 4); Q[0] = s.q; s.q("SELECT COUNT(*) FROM pairs"); r = random.Random(1)
            for kind in KINDS:
                todo, keys = statements(kind, n, r); pages, size = copied(os.path.abspath(red), s.p.pid, lambda: [s.q(sql) for sql in todo]); got[kind, name] = f"{pages / keys:8.2f} {size / keys:12,.0f}"
            s.stop()
        for kind in KINDS: print(f"{state:9}{kind:10} {got[kind, 'before']:>24} {got[kind, 'after']:>24}", flush=True)
    print("DONE"); sys.exit()
for state, n in folders.items():
    for cpus in CPUS:
        got = {}
        for turn in range(rounds):
            for name in ("before", "after") if turn % 2 == 0 else ("after", "before"):
                copy = f"{work}/run"; shutil.rmtree(copy, ignore_errors=True); shutil.copytree(f"{work}/{state}", copy); s = Server(before if name == "before" else after, copy, cpus)
                s.q("SELECT COUNT(*) FROM pairs"); r = random.Random(turn)
                for kind in KINDS:
                    if state == "memory" and kind == "overwrite": continue
                    todo, keys = statements(kind, n, r); c = s.cpu(); t = time.perf_counter()
                    for sql in todo: s.q(sql)
                    t = time.perf_counter() - t; got.setdefault((kind, name), []).append((t / keys * 1e6, (s.cpu() - c) / keys * 1e6))
                s.stop()
        for kind in KINDS:
            if (kind, "before") not in got: continue
            m = {name: [statistics.median(x[i] for x in got[kind, name]) for i in (0, 1)] for name in ("before", "after")}; pair = [statistics.median(a[i] / max(b[i], 1e-9) for a, b in zip(got[kind, "after"], got[kind, "before"])) for i in (0, 1)]
            print(f"{state:9}{cpus:5} {kind:10} {m['before'][0]:8.1f} ({m['before'][1]:6.1f}) {m['after'][0]:8.1f} ({m['after'][1]:6.1f})   {pair[0]:.2f}  {pair[1]:.2f}", flush=True)
print("DONE")
