"""commits.py speed NAME=PROGRAM ... | lease PROGRAM     B-696: single writes on a primary, and the log after a promotion by lease. Loopback, made-up data.
speed: 1 and 8 clients, INSERT and UPDATE of one row, with 0 and 1,000 extra tables (red.storage.metadata has one entry per table)."""
import glob, json, os, shutil, socket, struct, subprocess, sys, threading, time, urllib.error, urllib.request
P = 16100; W = os.path.abspath("w696"); ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | ({"REDDB_MEMORY_BUDGET": os.environ["BUDGET"]} if os.environ.get("BUDGET") else {})
def http(port, path, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=120) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except OSError as e: return 0, repr(e)
def must(port, q):
    s, t = http(port, "/query", {"query": q})
    if s != 200: raise SystemExit(f"{q[:80]}: {s} {t[:300]}")
    return [r["values"] for r in json.loads(t)["result"]["records"]]
def start(red, name, port, *extra, env={}):
    d = f"{W}/{name}"; os.makedirs(d, exist_ok=True); log = open(f"{W}/{name}.log", "ab")
    p = subprocess.Popen([red, "server", "--no-auth", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env={**ENV, **env}, stdout=log, stderr=log)
    for _ in range(400):
        if p.poll() is None and http(port, "/health")[0]: return p
        time.sleep(.1)
    raise SystemExit("does not start " + open(log.name, errors="replace").read()[-800:])
class Wire:
    def __init__(self, port):
        self.n = 0; self.s = socket.create_connection(("127.0.0.1", port), timeout=120); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode()); self.recv(); self.send(0x13, b"{}"); self.recv()
    def send(self, kind, body): self.n += 1; self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)
    def some(self, n):
        b = b""
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x: raise EOFError
            b += x
        return b
    def recv(self): size, kind, *_ = struct.unpack("<IBBHQ", self.some(16)); return kind, self.some(size - 16)
    def query(self, sql):
        b = sql.encode(); self.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0)); kind, body = self.recv()
        if kind != 2 or b'"ok":false' in body[:200]: raise RuntimeError(body[:300])
def cpu(p): f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def phase(p, kind, clients, first, seconds):
    count = [0] * clients; waits = []; stop = time.time() + seconds
    def run(k):
        c = Wire(P + 2); i = 0; mine = []
        while time.time() < stop:
            t = time.perf_counter()
            if kind == "insert": c.query(f"INSERT INTO t (id, n) VALUES ({first + i * clients + k}, 0)")
            else: c.query(f"UPDATE t SET n = n + 1 WHERE id = {(i * clients + k) * 7919 % 10000 + 1}")
            mine.append(time.perf_counter() - t); i += 1
        count[k] = i; waits.extend(mine)
    a = cpu(p); t = time.time(); ts = [threading.Thread(target=run, args=(k,)) for k in range(clients)]; [x.start() for x in ts]; [x.join() for x in ts]
    took = time.time() - t; n = sum(count); waits.sort()
    return n, dict(per_s=round(n / took), cpu_us=round((cpu(p) - a) / n * 1e6), p50_ms=round(waits[n // 2] * 1e3, 2), p99_ms=round(waits[n * 99 // 100] * 1e3, 2))
def speed(programs):
    for turn, order in enumerate((programs, programs[::-1])):
        for tables in (0, 1000):
            for name, red in order:
                shutil.rmtree(W, True); p = start(red, "a", P, "--role", "primary"); c = Wire(P + 2); c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
                for i in range(tables): c.query(f"CREATE TABLE extra_{i} (id INT, note TEXT)")
                for s in range(0, 10000, 500): c.query("INSERT INTO t (id, n) VALUES " + ",".join(f"({i + 1}, 0)" for i in range(s, s + 500)))
                n = 10001; updates = 0
                for clients in (1, 8):
                    done, r = phase(p, "insert", clients, n, 8); print("SPEED", json.dumps(dict(program=name, turn=turn, tables=tables, kind="insert", clients=clients, **r)), flush=True); n += done + clients * 5000 + 10**6
                    done, r = phase(p, "update", clients, 0, 8); print("SPEED", json.dumps(dict(program=name, turn=turn, tables=tables, kind="update", clients=clients, **r)), flush=True); updates += done
                got = must(P, "SELECT SUM(n) AS s FROM t")[0]["s"]; print("RIGHT" if got == updates else f"WRONG {got} {updates}", flush=True); p.kill(); p.wait()
def newest(name):
    """Timeline folders of one server, with the size of their log."""
    return {int(d.rsplit("-", 1)[1]): sum(os.path.getsize(f) for f in glob.glob(d + "/wal/*")) for d in sorted(glob.glob(f"{W}/{name}/**/timeline-0*", recursive=True)) if os.path.isdir(d)}
def lease(red):
    bad = 0
    def check(what, good, more=""): nonlocal bad; bad += not good; print("PASS" if good else "FAIL", what, more, flush=True)
    shutil.rmtree(W, True); os.makedirs(W + "/shared"); env = {"RED_BACKEND": "fs", "RED_FS_PATH": W + "/shared"}
    a = start(red, "a", P, "--role", "primary"); b = start(red, "b", P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}", env=env)
    must(P, "CREATE TABLE t (id INT, n INT)"); [must(P, f"INSERT INTO t (id, n) VALUES ({i}, 1)") for i in range(20)]
    for _ in range(100):
        s, t = http(P + 10, "/query", {"query": "SELECT id FROM t"})
        if s == 200 and len(json.loads(t)["result"]["records"]) == 20: break
        time.sleep(.2)
    time.sleep(2); a.kill(); a.wait(); s, t = http(P + 10, "/admin/failover/promote", {"holder_id": "b", "ttl_ms": 60000}); check("promotion by lease", s == 200, t[:300])
    before = newest("b"); [must(P + 10, f"INSERT INTO t (id, n) VALUES ({i}, 2)") for i in range(20, 40)]; time.sleep(1); after = newest("b")
    check("the log grows in timeline 2 only", after.get(2, 0) > before.get(2, 0) and after.get(1, 0) == before.get(1, 0), f"{before} {after}")
    b.kill(); b.wait(); b = start(red, "b", P + 10, "--role", "primary", env={"RED_REPLICATION_TERM": "2"}); before = newest("b"); [must(P + 10, f"INSERT INTO t (id, n) VALUES ({i}, 3)") for i in range(40, 60)]; time.sleep(1); after = newest("b")
    check("after a restart the log grows in timeline 2 only", after.get(2, 0) > before.get(2, 0) and after.get(1, 0) == before.get(1, 0), f"{before} {after}"); check("rows", len(must(P + 10, "SELECT id FROM t")) == 60)
    os.rename(W + "/a", W + "/a-before")  # the runbook: every other server starts with an empty folder and the new term
    a = start(red, "a", P, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+11}", env={"RED_REPLICATION_TERM": "2"}); n = 0
    for _ in range(150):
        s, t = http(P, "/query", {"query": "SELECT id FROM t"}); n = len(json.loads(t)["result"]["records"]) if s == 200 else (s, t[:200])
        if n == 60: break
        time.sleep(.2)
    check("the old primary, started as the runbook says, has every row", n == 60, str(n)); a.kill(); b.kill(); a.wait(); b.wait(); print("FAIL", bad); sys.exit(bool(bad))
if sys.argv[1] == "speed": speed([a.split("=", 1) for a in sys.argv[2:]])
else: lease(os.path.abspath(sys.argv[2]))
