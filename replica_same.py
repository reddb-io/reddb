# usage: replica_same.py <red> <new work folder> [seconds=60]     B-749
# Mixed writes over RedWire while the replica is killed again and again. In the end it must have exactly the primary's
# rows, also through its indexes, and again after a new copy, and after a kill of both.
import json, os, random, shutil, socket, struct, subprocess, sys, threading, time, urllib.error, urllib.request
RED, W, SECONDS = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), float(sys.argv[3]) if len(sys.argv) > 3 else 60
os.makedirs(W); P, R = 29900, 29910; env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; procs = {}; bad = 0
def http(port, path, body=None, wait=300):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=wait) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except OSError as e: return 0, repr(e)
def rows(port, q):
    s, t = http(port, "/query", {"query": q})
    return [tuple(r["values"].values()) for r in json.loads(t)["result"]["records"]] if s == 200 else f"{s} {t[:200]}"
def start(name):
    port = {"a": P, "b": R}[name]; extra = ["--role", "primary"] if name == "a" else ["--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}"]
    os.makedirs(f"{W}/{name}", exist_ok=True)
    p = procs[name] = subprocess.Popen([RED, "server", "--no-auth", "--path", f"{W}/{name}/a.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env=env, stdout=open(f"{W}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        if p.poll() is None and http(port, "/health", wait=5)[0]: return
        time.sleep(.1)
    raise SystemExit(f"{name} does not start " + open(f"{W}/{name}.log", errors="replace").read()[-1500:])
def kill(name): procs[name].kill(); procs[name].wait()
class Wire:
    def __init__(s, port):
        s.n = 0; s.s = socket.create_connection(("127.0.0.1", port), timeout=120); s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.s.sendall(bytes([0xFE, 1]))
        s.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "same"}).encode()); s.recv(); s.send(0x13, b"{}"); s.recv()
    def send(s, kind, body): s.n += 1; s.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, s.n) + body)
    def some(s, n):
        b = b""
        while len(b) < n:
            x = s.s.recv(n - len(b))
            if not x: raise EOFError
            b += x
        return b
    def recv(s): size, kind, *_ = struct.unpack("<IBBHQ", s.some(16)); return kind, s.some(size - 16)
    def query(s, sql):
        b = sql.encode(); s.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0)); kind, body = s.recv()
        return kind == 2 and b'"ok":false' not in body[:200], body[:200]
def load(seconds, seed):
    end = time.monotonic() + seconds; done = {}; errors = []; lock = threading.Lock()
    def client(k):
        r = random.Random(seed * 100 + k); w = Wire(P + 2); mine = {}; new = seed * 10_000_000 + k * 1_000_000
        while time.monotonic() < end:
            x, i = r.random(), r.randrange(ROWS)
            if x < .25: new += 1; kind, q = "insert", [f"INSERT INTO t (id, n, txt) VALUES ({new}, {r.randrange(50)}, 'new {new}')"]
            elif x < .70: kind, q = "update", [f"UPDATE t SET n = {r.randrange(50)}, txt = 'u{r.randrange(10**6)}' WHERE id = {i}"]
            elif x < .75: kind, q = "update of 20 rows", [f"UPDATE t SET n = n + 1 WHERE id BETWEEN {i} AND {i + 19}"]
            elif x < .85: kind, q = "delete", [f"DELETE FROM t WHERE id = {i}"]
            elif x < .90: kind, q = "insert again", [f"INSERT INTO t (id, n, txt) VALUES ({i}, 1, 'again') ON CONFLICT (id) DO UPDATE SET n = 77"]
            else:
                kind = "rollback" if x < .96 else "commit"; new += 1
                q = ["BEGIN", f"UPDATE t SET txt = '{kind} {k}' WHERE id = {i}", f"INSERT INTO t (id, n, txt) VALUES ({new}, 3, '{kind}')", f"UPDATE t SET n = 9 WHERE id = {new}", f"DELETE FROM t WHERE id = {r.randrange(ROWS)}", kind.upper()]
            for text in q:
                ok, body = w.query(text)
                if not ok:
                    if b"onflict" not in body: errors.append((text, body))
                    if len(q) > 1: w.query("ROLLBACK")
                    break
            mine[kind] = mine.get(kind, 0) + 1
        with lock:
            for a, b in mine.items(): done[a] = done.get(a, 0) + b
    T = [threading.Thread(target=client, args=(k,)) for k in range(4)]; [x.start() for x in T]; return T, done, errors
def compare(when, wait=600):
    global bad; begun = time.monotonic(); count = "SELECT COUNT(*), SUM(n) FROM t"
    while time.monotonic() - begun < wait:
        if rows(P, count) == rows(R, count) and rows(P, "SELECT id, n, txt FROM t ORDER BY id") == rows(R, "SELECT id, n, txt FROM t ORDER BY id"): break
        time.sleep(1)
    took = time.monotonic() - begun; all_ = "SELECT id, n, txt FROM t ORDER BY id"; a, b = rows(P, all_), rows(R, all_)
    checks = {"all rows": a == b and len(a) > 0, "no id twice": len({x[0] for x in b}) == len(b), "count": rows(P, count) == rows(R, count) == [(len(a), sum(x[1] for x in a))]}
    for n in (0, 3, 9, 49, 77): q = f"SELECT id FROM t WHERE n = {n}"; checks[f"index n = {n}"] = sorted(rows(R, q)) == sorted((x[0],) for x in a if x[1] == n)
    checks["by id"] = all(rows(R, f"SELECT n, txt FROM t WHERE id = {x[0]}") == [x[1:]] for x in random.Random(1).sample(a, 200))
    wrong = [k for k, v in checks.items() if not v]; bad += len(wrong)
    print(("FAIL " + str(wrong) + f" primary only {list(set(a) - set(b))[:3]} replica only {list(set(b) - set(a))[:3]}") if wrong else "PASS", when, f"{len(a)} rows, same after {took:.1f} s", flush=True)
ROWS = 20000
try:
    start("a")
    for q in ("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)", "CREATE INDEX by_n ON t (n)"): print(http(P, "/query", {"query": q})[0], q)
    for s in range(0, ROWS, 500): http(P, "/query", {"query": "INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i}, {i % 50}, 'start')" for i in range(s, s + 500))})
    start("b"); T, done, errors = load(SECONDS, 1); kills = 0
    while any(t.is_alive() for t in T): time.sleep(random.uniform(3, 9)); kill("b"); kills += 1; start("b")
    [t.join() for t in T]; print(done, f"{kills} kills of the replica, {len(errors)} errors {errors[:2]}"); compare("after kills of the replica:")
    kill("b"); shutil.rmtree(f"{W}/b"); start("b"); T, done, errors = load(15, 2); [t.join() for t in T]; print(done, len(errors), errors[:1]); compare("new copy during writes:")
    kill("b"); kill("a"); start("a"); start("b"); T, done, errors = load(15, 3); [t.join() for t in T]; print(done, len(errors), errors[:1]); compare("after a kill of both:")
    http(P, "/checkpoint", {}); http(R, "/checkpoint", {}); procs["b"].terminate(); procs["b"].wait(); start("b"); T, done, errors = load(15, 4); [t.join() for t in T]; print(done, len(errors), errors[:1]); compare("after a checkpoint and a normal restart of the replica:")
finally:
    for p in procs.values(): p.kill(); p.wait()
print("RESULT", "PASS" if not bad else f"{bad} FAIL"); sys.exit(bool(bad))
