# vkeep.py NEW OLD OUTDIR [TURNS]   Loopback only, throwaway data.
# NEW saves only what changed. Clients insert, change and delete vectors, Turbo vectors, nodes and table rows while checkpoints run; the server is killed
# before, during and after a checkpoint. After every start EVERY vector, node and row is compared with what was confirmed. Then: stop, copy, replica, OLD and back.
import http.client, json, math, os, random, re, shutil, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor
os.environ["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug"
NEW, OLD, OUT = (os.path.abspath(x) for x in sys.argv[1:4]); TURNS = int(sys.argv[4]) if len(sys.argv) > 4 else 40
sys.argv = ["vload.py", "0", "0", "0", "x"]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import vload
os.makedirs(OUT, exist_ok=True); BASE = 15900; bad = 0; DIM = 16
def say(ok, what, more=""):
    global bad
    bad += not ok; print("ok" if ok else "NO", what, more, flush=True)
class Server:
    all = []
    def __init__(self, red, folder, port=BASE, *more, env=None, role="standalone"):
        Server.all.append(self); self.red, self.folder, self.port, self.more, self.env, self.role = red, folder, port, more, env or {}, role; os.makedirs(folder, exist_ok=True); self.start()
    def start(self):
        t = time.time(); log = open(self.folder + ".log", "ab")
        self.p = subprocess.Popen([self.red, "server", "--role", self.role, "--no-auth", "--http", "--grpc", "--path", self.folder + "/a.rdb", "--http-bind", f"127.0.0.1:{self.port}", "--wire-bind", f"127.0.0.1:{self.port + 50}", "--grpc-bind", f"127.0.0.1:{self.port + 25}", *self.more], stdout=log, stderr=log, env={**os.environ, "RED_BACKUP_ON_SHUTDOWN": "0", **self.env})
        while True:
            try: self.http("GET", "/health"); return self
            except OSError:
                if self.p.poll() is not None or time.time() - t > 90: raise SystemExit(f"does not start: {self.folder}: " + open(self.folder + ".log", errors="replace").read()[-2500:])
                time.sleep(.02)
    def http(self, method, path, body=None):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=90); c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"}); r = c.getresponse(); return r.status, r.read().decode()
    def sql(self, q):
        s, b = self.http("POST", "/query", {"query": q})
        if s != 200: raise RuntimeError(q[:90] + " -> " + b[:300])
        return json.loads(b)
    def wire(self): vload.WIRE = self.port + 50; return vload.Wire()
    def kill(self): self.p.kill(); self.p.wait()
    def stop(self): self.p.terminate(); self.p.wait()
HUB = []  # rids of the ten nodes that the edges join
def value(kind, i, v):
    if kind == "e": return [v, str(HUB[i % 10]), str(HUB[(i * 7 + 1) % 10])]
    if kind in "gt": return v
    r = random.Random(i * 1000 + v); return [r.randrange(-128, 128) / 16 for _ in range(DIM)]
def literal(x): return "[" + ",".join(map(str, x)) + "]"
HEAD = {"v": "INSERT INTO v VECTOR (dense, content) VALUES ", "q": "INSERT INTO q VECTOR (dense, content) VALUES ", "g": "INSERT INTO g NODE (label, n) VALUES ", "e": "INSERT INTO e EDGE (label, from, to, weight, n) VALUES ", "t": "INSERT INTO t (id, n) VALUES "}
def one(kind, i):
    if kind in "vq": return f"({literal(value(kind, i, 0))},'{kind}_{i}')"
    if kind == "e": x = value(kind, i, 0); return f"('e_{i}', {x[1]}, {x[2]}, 1.0, 0)"
    return f"('g_{i}', 0)" if kind == "g" else f"({i}, 0)"
def put(kind, ids): return HEAD[kind] + ",".join(one(kind, i) for i in ids)
def where(kind, i): return f" WHERE id = {i}" if kind == "t" else f" WHERE label = '{kind}_{i}'" if kind in "ge" else f" WHERE content = '{kind}_{i}'"
def dicts(x, *keys):
    if isinstance(x, dict):
        if all(k in x for k in keys): yield x; return
        for y in x.values(): yield from dicts(y, *keys)
    elif isinstance(x, list):
        for y in x: yield from dicts(y, *keys)
def read(s, kind):
    """Everything stored: {id: value}, {id: rid}; an id found twice is reported."""
    out, rid, twice = {}, {}, []
    def add(i, x, r=None):
        if i in out: twice.append(i)
        out[i] = x; rid[i] = r
    if kind == "t": [add(int(d["id"]), int(d["n"])) for d in dicts(s.sql("SELECT id, n FROM t"), "id", "n")]
    else:
        at = 0
        while True:
            code, body = s.http("GET", f"/collections/{kind}/scan?offset={at}&limit=1000")
            if code != 200: raise RuntimeError(body[:300])
            items = json.loads(body)["items"]
            for x in items:
                who, data = x["identity"], x["data"]; r = int(x.get("rid", x.get("id", 0)))
                if kind in "vq": add(int(data["content"][2:]), data["dense"], r)
                elif kind == "g": add(int(who["label"][2:]), int(data["properties"]["n"]), r)
                elif "from_node" in who: add(int(who["label"][2:]), [int(data["properties"]["n"]), who["from_node"], who["to_node"]], r)
                else: HUBS.setdefault(who["label"], r)
            if not items: break
            at += len(items)
    return out, rid, twice
KINDS = "vqget"; HUBS = {}
class Model:
    """What each id may be: a set of versions, None = not there."""
    def __init__(self): self.may = {k: {} for k in KINDS}; self.lock = threading.Lock(); self.rid = {k: {} for k in KINDS}; self.top = 0
    def sure(self, kind, i, v): self.may[kind][i] = {v}
    def perhaps(self, kind, i, v): self.may[kind].setdefault(i, {None}).add(v)
    def compare(self, s, what, settle=True):
        for kind in KINDS:
            have, rid, twice = read(s, kind); wrong = []
            for i, may in self.may[kind].items():
                got = next((v for v in may if (v is None and i not in have) or (v is not None and i in have and have[i] == value(kind, i, v))), "none")
                if got == "none": wrong.append((i, sorted(map(str, may)), str(have.get(i))[:60]))
                elif settle: self.may[kind][i] = {got}
            extra = set(have) - set(self.may[kind]); there = sum(1 for m in self.may[kind].values() if None not in m)
            if wrong or extra or twice: say(False, f"{what}: {kind}", f"{len(wrong)} wrong {wrong[:4]}, {len(extra)} extra {sorted(extra)[:4]}, {len(twice)} twice {twice[:4]}")
            self.rid[kind] = rid; self.there = {**getattr(self, "there", {}), kind: there}
    def now(self, kind): return {i: next(iter(m)) for i, m in list(self.may[kind].items()) if m != {None} and len(m) == 1}
def search(s, m, what, r, look, modes=("APPROXIMATE", "EXACT")):
    """Exact search against own arithmetic, approximate search finds the vector itself, deleted ones stay away."""
    w = s.wire()
    for kind in "vq":
        versions = m.now(kind)
        now = {i: value(kind, i, v) for i, v in versions.items()}; norm = {i: math.sqrt(sum(a * a for a in x)) or 1 for i, x in now.items()}
        for _ in range(4):
            q = [r.randrange(-128, 128) / 16 for _ in range(DIM)]; best = sorted(((sum(a * b for a, b in zip(q, x)) / norm[i], i) for i, x in now.items()), reverse=True)[:10]
            got = {int(x) for x in re.findall(kind.encode() + rb'_(\d+)\b', w.ask(f"VECTOR SEARCH {kind} SIMILAR TO {literal(q)} MODE EXACT LIMIT 10"))}
            if got != {i for _, i in best}: say(False, f"{what}: exact search in {kind}", f"{sorted(got)} instead of {sorted(i for _, i in best)}")
        ids = [i for i in look[kind] if i in now]; ids = r.sample(ids, min(25, len(ids))) + r.sample(sorted(now), 15); gone = [i for i, x in m.may[kind].items() if x == {None}]; gone = r.sample(gone, min(10, len(gone)))
        for mode in modes:
            hit = lambda i, v: i in {int(x) for x in re.findall(kind.encode() + rb'_(\d+)\b', w.ask(f"VECTOR SEARCH {kind} SIMILAR TO {literal(value(kind, i, v))} MODE {mode} LIMIT 1"))}
            miss = [i for i in ids if not hit(i, versions[i])]; shown = [i for i in gone if any(hit(i, v) for v in range(2))]
            if miss or shown: say(False, f"{what}: {mode} in {kind}", f"stored but not found {miss[:5]} ({len(miss)} of {len(ids)}), deleted but found {shown[:5]}")
def turn(s, m, r, n):
    """Four clients change their own ids; checkpoints run; the server is killed."""
    stop = threading.Event(); touched = {k: set() for k in KINDS}; counts = {"sure": 0, "open": 0}; http_ok = [0, 0]
    # Clients work on disjoint IDs from a single snapshot, before any writes.
    before = {k: m.now(k) for k in KINDS}
    batches = []
    ready = threading.Barrier(5, timeout=30)
    def client(c, seed):
        x = random.Random(seed); w = s.wire(); mine = {k: [i for i in before[k] if i % 4 == c and (k in "get" or i in m.rid[k])] for k in KINDS}; [x.shuffle(v) for v in mine.values()]
        ready.wait()
        while not stop.is_set():
            kind = x.choice("vvvqqqget"); do = x.random(); ops = []
            if do < .55:
                with m.lock: a = m.top; m.top += 1600
                ids = [i for i in range(a, a + 1600) if i % 4 == c][:x.choice((1, 5, 60, 100, 400))]; ops = [(i, 0) for i in ids]; sqls = [put(kind, ids[k:k + 60]) for k in range(0, len(ids), 60)]; undo = x.random() < .1
                if len(sqls) > 1 or undo: sqls = ["BEGIN"] + sqls + ["ROLLBACK" if undo else "COMMIT"]
            elif not mine[kind]: continue
            elif do < .8:
                i = mine[kind].pop(); undo = False; old = before[kind][i]; ops = [(i, old + 1)]
                if kind in "vq": sqls = None
                else: sqls = ["UPDATE " + {"g": "g NODES", "e": "e EDGES", "t": "t"}[kind] + f" SET n = {old + 1}" + where(kind, i)]
            else: i = mine[kind].pop(); undo = False; ops = [(i, None)]; sqls = [f"DELETE FROM {kind}" + where(kind, i)]
            if len(ops) > 1: batches.append((kind, ids))
            for i, v in ops: m.perhaps(kind, i, v) if not undo else m.may[kind].setdefault(i, {None})
            touched[kind].update(i for i, _ in ops)
            try:
                if sqls is None:
                    code, body = s.http("PATCH", f"/collections/{kind}/entities/{m.rid[kind][i]}", {"fields": {"dense": value(kind, i, ops[0][1])}})
                    if code != 200: raise RuntimeError(f"PATCH {code} {body[:200]}")
                else: [w.ask(q) for q in sqls]
            except (OSError, EOFError, http.client.HTTPException): counts["open"] += 1; return
            except RuntimeError as e:
                if stop.is_set() or s.p.poll() is not None: return
                say(False, f"turn {n}: a write failed", str(e)[:250]); return
            if not undo: [m.sure(kind, i, v) for i, v in ops]
            counts["sure"] += 1
    pool = ThreadPoolExecutor(max_workers=5)
    ts = [pool.submit(client, c, r.random()) for c in range(4)]
    ready.wait()
    def saves(k):
        for _ in range(k):
            time.sleep(r.uniform(.05, .35)); code, body = s.http("POST", "/checkpoint")
            if code != 200: say(False, f"turn {n}: checkpoint", body[:200])
    how = n % 4; saves(r.randrange(0, 4)); label = "any time"
    if how == 0: time.sleep(r.uniform(.05, 1))  # any time
    elif how in (1, 2):  # inside a checkpoint
        # Keep a known uncommitted vector through the checkpoint. It must never appear.
        pending = s.wire(); pending.ask("BEGIN"); pending.ask(put("v", [1000000000+n]))
        def one():
            try:
                code, body = s.http("POST", "/checkpoint")
                if code != 200: say(False, f"turn {n}: checkpoint", body[:200])
            except (OSError, http.client.HTTPException): pass
        with open(s.folder + ".log", "rb") as trace:
            trace.seek(0, 2); start = trace.tell()
            request = pool.submit(one); end = time.monotonic()+1
            while not request.done() and time.monotonic() < end:
                if b"checkpoint phase started" in trace.read(): break
                time.sleep(.0005)
            s.kill()
            trace.seek(start); lines = trace.read().splitlines()
            events = [l for l in lines if b"checkpoint phase " in l or b"checkpoint held writers" in l]
            label = "inside" if events and b"phase started" in events[-1] else "checkpoint requested"
            request.result()
    else: saves(1); label = "after"
    if how not in (1,2): s.kill()
    stop.set(); pool.shutdown(); [t.result() for t in ts]
    return touched, counts, label, batches
def copies(folder):
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(folder + ".log", errors="replace").read()); out = {}
    for line in log.splitlines():
        if "whole collection" in line:
            c = re.search(r'collection="?([\w.]+)', line); why = re.search(r'reason="?([^"]+)', line); k = f"{c and c[1]}: {why and why[1][:70]}"
            if k[0] in KINDS and k[1] == ":": out[k] = out.get(k, 0) + 1
    return out
def size(f): return f"{sum(os.path.getsize(os.path.join(d, x)) for d, _, fs in os.walk(f) for x in fs) / 1e6:.1f} MB"
def tables(s):
    for q in (f"CREATE VECTOR v DIM {DIM} METRIC cosine", f"CREATE COLLECTION q KIND vector.turbo DIM {DIM}", "CREATE GRAPH g", "CREATE GRAPH e", "INSERT INTO e NODE (label, n) VALUES " + ",".join(f"('h_{k}', 0)" for k in range(10)), "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)"): s.sql(q)
    HUBS.clear(); read(s, "e"); HUB[:] = [HUBS[f"h_{k}"] for k in range(10)]
def run(name, first, red, root):
    f = f"{root}/{name}"; r = random.Random(11); m = Model(); s = Server(first, f)
    tables(s); w = s.wire()
    for kind in KINDS:
        for a in range(0, 12000 if kind not in "ge" else 4000, 60): ids = range(a, a + 60); w.ask(put(kind, ids)); [m.sure(kind, i, 0) for i in ids]
    m.top = 100000; m.compare(s, f"{name}: first load"); s.stop(); s = Server(red, f); m.compare(s, f"{name}: folder opened"); total = 0
    inside = 0
    for n in range(TURNS):
        before = bad; touched, counts, how, batches = turn(s, m, r, n); total += counts["sure"]; s.start(); m.compare(s, f"{name}: turn {n}, killed {how}"); search(s, m, f"{name}: turn {n}, killed {how}", r, touched)
        inside += how == "inside"
        for k, ids in batches:
            found = sum(i in m.rid[k] for i in ids)
            if found not in (0, len(ids)): say(False, f"{name}: turn {n}: partial batch {k}", (found, len(ids)))
        print(f"   turn {n} {how}: {counts['sure']} confirmed, {counts['open']} open, stored {m.there}", flush=True)
        if bad - before > 3: break
    say(n+1 == TURNS and (TURNS < 40 or inside > 0), f"{name}: {n+1} turns done, {inside} in a traced phase, {total} confirmed operations; PROBLEMS so far {bad}"); print("   whole copies:", copies(f), "folder", size(f), flush=True)
    s.stop(); s.start(); m.compare(s, f"{name}: stopped and started"); search(s, m, f"{name}: stopped and started", r, {k: [] for k in KINDS}); s.stop(); return m, r
def step(what, f, *a):
    before = bad
    try: f(*a); say(True, what, "" if bad == before else "WITH PROBLEMS")
    except (Exception, SystemExit) as e: import traceback; say(False, f"{what} stopped", repr(e)[:1500] + ' ' + traceback.format_exc()[-900:].replace(chr(10), ' | '))
    finally: [s.kill() for s in Server.all]; Server.all.clear()
# Appended to vkeep.py's server, model, search and data helpers.
KINDS = "vq"
root = tempfile.mkdtemp(prefix="vtarget.", dir="/var/tmp")
server = Server(NEW, root + "/vectors")
model = Model()
r = random.Random(531)

def insert(w, k, start, count):
    for a in range(start, start + count, 60):
        ids = range(a, min(a+60, start+count))
        w.ask(put(k, ids))
        for i in ids:
            model.sure(k, i, 0)

def checkpoint():
    code, body = server.http("POST", "/checkpoint")
    if code != 200:
        raise RuntimeError((code, body[:180]))

def targeted(k, delay):
    tag = ('checkpoint phase started phase="collection" collection="' + k + '"').encode()
    with open(server.folder + ".log", "rb") as trace, ThreadPoolExecutor(1) as pool:
        trace.seek(0, 2)
        start = trace.tell()
        future = pool.submit(checkpoint)
        until = time.monotonic() + 10
        buf = b""
        while time.monotonic() < until and not future.done():
            buf += trace.read()
            if tag in re.sub(rb"\x1b\[[0-9;]*m", b"", buf):
                if delay:
                    time.sleep(delay)
                break
            buf = buf[-512:]
            time.sleep(.00015)
        server.kill()
        try:
            future.result()
        except (OSError, http.client.HTTPException):
            pass
        trace.seek(start)
        log = re.sub(rb"\x1b\[[0-9;]*m", b"", trace.read())
        phases = [line for line in log.splitlines() if b"checkpoint phase " in line or b"checkpoint held writers" in line]
        inside = bool(phases and tag in phases[-1])
        full = bool(re.search(rb"whole collection.*collection=\"?" + k.encode() + rb'\b', log))
        return inside, full

try:
    w = server.wire()
    w.ask("CREATE VECTOR v DIM 16 METRIC cosine")
    w.ask("CREATE COLLECTION q KIND vector.turbo DIM 16")
    for k in KINDS:
        insert(w, k, 0, 12000)
    checkpoint()
    model.compare(server, "seed")
    hit = dict.fromkeys(KINDS, 0)
    for n in range(16):
        k = KINDS[n % 2]
        w = server.wire()
        a = 12000 + n * 2400
        insert(w, k, a, 2400)
        i = 100 + n
        code, body = server.http("PATCH", f"/collections/{k}/entities/{model.rid[k][i]}", {"fields": {"dense": value(k, i, 1)}})
        if code != 200:
            raise RuntimeError((code, body[:180]))
        model.sure(k, i, 1)
        w.ask(f"DELETE FROM {k}" + where(k, i+1000))
        model.sure(k, i+1000, None)
        w.ask("BEGIN")
        w.ask(put(k, [1000000 + n]))
        w.ask("ROLLBACK")
        inside, full = targeted(k, [.0004, .001, .002, 0][n//2 % 4])
        hit[k] += int(inside and not full)
        server.start()
        model.compare(server, f"restart {n}")
        search(server, model, f"restart {n}", r, {kk: [i, a, a+2399] if kk == k else [] for kk in KINDS})
        print("TURN", n, k, "inside", inside, "full copy logged", full, "stored", model.there, "bad", bad, flush=True)
        checkpoint()
        if min(hit.values()) >= 3 or bad:
            break
    say(min(hit.values()) >= 3, "verified interruptions by vector collection without logged full copy", hit)
finally:
    server.kill()
    shutil.copy(server.folder+".log", OUT)
print("PROBLEMS", bad)
sys.exit(bad > 0)
