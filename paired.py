"""One fixed population and one set of IDs for each document UPDATE comparison."""
import collections, concurrent.futures, hashlib, json, os, random, shutil, socket, struct
import statistics, subprocess, sys, tempfile, threading, time, urllib.request
from pathlib import Path

assert sys.platform == "linux" and __debug__
programs = {k: Path(v).resolve(strict=True) for k, v in zip(("base", "change"), sys.argv[1:], strict=True)}
size = 400_000
ranges = [(0, 100_000), (10_000_000, 80_000), (20_000_000, 220_000)]
port = 48507
WIRE = port + 2
MAGIC, MINOR, KIND_RESULT = 0xFE, 1, 2

class Wire:
    def __init__(self):
        self.n = 0; self.s = socket.create_connection(("127.0.0.1", WIRE), timeout=120); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([MAGIC, MINOR]))
        self.send(0x10, json.dumps({"versions": [MINOR], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode()); self.recv()
        self.send(0x13, b"{}"); self.recv()
    def send(self, kind, body):
        self.n += 1; self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)
    def some(self, n):
        b = bytearray()
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x: raise EOFError
            b += x
        return bytes(b)
    def recv(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16)); return kind, self.some(size - 16)
    def query(self, frame):
        self.send(0x28, frame); kind, body = self.recv()
        if kind != KIND_RESULT or b'"ok":false' in body[:200]: raise RuntimeError(body[:300])
        return body

def frame(sql): b = sql.encode(); return struct.pack("<I", len(b)) + b + struct.pack("<I", 0)
PAD='x'*150
def doc(i):
    return "(" + json.dumps(dict(id=i,n=0,region=("eu","us")[i%2],tags=["a",f"g{i%8}"],profile=dict(org=f"org{i%50}",prefs=dict(theme="dark",level=i%7)),note=PAD),separators=(",",":")) + ")"
def keys(k,n,first):
    rng=random.Random(first*10+k)
    return [rng.randrange(size//4) for _ in range(n)]
sample=[keys(k,6,40_000_000) for k in range(8)]
flat=[v for s in sample for v in s]
warm=keys(0,size//10,30_000_000)
expected=collections.Counter(warm)

assert len(flat) == len(set(flat)) == 48
final = expected.copy()
final.update(flat)
def checkpoint():
    req=urllib.request.Request(f'http://127.0.0.1:{port}/checkpoint',b'{}',{'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=180) as reply:
        raw=reply.read()
        assert reply.status==200 and b'"ok":false' not in raw,(reply.status,raw[:200])
def boot(exe,db,title):
    global port, WIRE
    for trial in range(64):
        port=random.SystemRandom().randrange(30200,47500)
        try:
            for n in range(3):
                with socket.socket() as sock:sock.bind(('127.0.0.1',port+n))
            break
        except OSError:continue
    else:raise RuntimeError("no free local ports")
    WIRE=port+2
    flags={k:v for k,v in os.environ.items() if not k.startswith(('RED_','REDDB_'))}
    with (out/(title+'.log')).open('wb') as log:
        p=subprocess.Popen([str(exe),'server','--path',str(db/'data.rdb'),'--http-bind',f'127.0.0.1:{port}','--grpc-bind',f'127.0.0.1:{port+1}','--wire-bind',f'127.0.0.1:{port+2}'],env=flags,cwd=out,stdout=log,stderr=log,stdin=subprocess.DEVNULL)
    try:
        for _ in range(900):
            if p.poll() is not None:raise RuntimeError(f'server {title} exited {p.returncode}')
            try:
                w=Wire()
                w.s.settimeout(240)
                return p,w
            except (OSError,EOFError):time.sleep(.2)
        raise TimeoutError(title)
    except BaseException:
        if p.poll() is None:p.kill();p.wait(30)
        raise

def stop(p, w):
    w.s.close()
    assert p.poll() is None, p.returncode
    p.kill()
    assert p.wait(timeout=30) == -9

def affected(body, want):
    result = json.loads(body)
    assert result.get("affected_rows") == want, (want, body[:350])

def run(w, sql):
    return w.query(frame(sql))

def rows(w, sql):
    return [r["values"] for r in json.loads(run(w, sql))["result"]["records"]]

def number(w, sql):
    values = rows(w, sql)
    assert len(values) == 1 and isinstance(values[0]["x"], (int, float)), (sql, values[:2])
    return values[0]["x"]

def check(w, label, exp, every):
    assert number(w, "SELECT COUNT(*) AS x FROM d") == size
    assert number(w, "SELECT SUM(n) AS x FROM d") == sum(exp.values())
    for key in flat:
        assert number(w, f"SELECT n AS x FROM d WHERE id = {key}") == exp[key], (label, key, exp[key])
    checked = 0
    if every:
        for first, count in ranges:
            for lo in range(first, first + count, 20000):
                hi = min(lo + 20000, first + count)
                batch = rows(w, f"SELECT id, n FROM d WHERE id >= {lo} AND id < {hi}")
                seen = set()
                for row in batch:
                    k, n = row["id"], row["n"]
                    assert isinstance(k, (int, float)) and int(k) == k and lo <= k < hi and k not in seen, (label, k, lo, hi)
                    assert n == exp[k], (label, k, n, exp[k])
                    seen.add(k)
                assert len(seen) == hi - lo, (label, lo, hi, len(seen))
                checked += len(seen)
        assert checked == size
    print("RIGHT", label, size, sum(exp.values()), len(flat), checked, flush=True)

def controls(exe, label, db):
    db.mkdir()
    p,w = boot(exe, db, label+"-controls")
    try:
        run(w, "CREATE DOCUMENT counters")
        run(w, "CREATE INDEX counters_id ON counters USING HASH (id)")
        affected(run(w, 'INSERT INTO counters DOCUMENT VALUES ({"id":700,"slot":1,"n":10}),({"id":700,"slot":2,"n":20}),({"id":800,"slot":3,"n":30}),({"id":900,"slot":4,"n":40})'),4)
        peer = Wire()
        try:
            run(peer,"BEGIN")
            affected(run(peer,"UPDATE counters SET n = n + 10 WHERE id = 900"),1)
            affected(run(w,"UPDATE counters SET n = n + 1 WHERE id = 700"),2)
            run(peer,"ROLLBACK")
            assert values(w) == [(1,700,11),(2,700,21),(3,800,30),(4,900,40)]
            affected(run(peer,"UPDATE counters SET id = 800 WHERE slot = 1"),1)
            affected(run(peer,"UPDATE counters SET id = 700 WHERE slot = 3"),1)
            affected(run(w,"UPDATE counters SET n = n + 1 WHERE id = 700"),2)
            run(w,"BEGIN")
            affected(run(w,"UPDATE counters SET n = n + 10 WHERE id = 700"),2)
            run(w,"ROLLBACK")
            assert values(w) == [(1,800,11),(2,700,22),(3,700,31),(4,900,40)]
        finally: peer.s.close()
    finally: stop(p,w)
    p,w = boot(exe, db, label+"-controls-reopen")
    try: assert values(w) == [(1,800,11),(2,700,22),(3,700,31),(4,900,40)]
    finally: stop(p,w)
    print("CONTROLS",label,"live and reopened",flush=True)

def values(w):
    return sorted((r["slot"],r["id"],r["n"]) for r in rows(w, "SELECT slot, id, n FROM counters"))

def increment(k):
    return frame(f"UPDATE d SET n = n + 1 WHERE id = {k}")

def measure(clients):
    starts = []
    ready = threading.Barrier(clients, timeout=120, action=lambda: starts.append(time.perf_counter_ns()))
    def work(keys):
        c = Wire()
        c.s.settimeout(240)
        requests = [increment(k) for k in keys]
        replies, latencies = [], []
        try:
            ready.wait()
            for payload in requests:
                start = time.perf_counter_ns()
                reply = c.query(payload)
                end = time.perf_counter_ns()
                replies.append(reply)
                latencies.append(end - start)
            return end, replies, latencies
        finally:
            c.s.close()
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(work,keys) for keys in (sample if clients == 8 else [flat])]
        results = [f.result() for f in futures]
    elapsed = (max(t for t,_,_ in results) - starts[0]) / 1e9
    for _, replies, _ in results:
        for reply in replies:
            affected(reply, 1)
    latencies = [v for _,_,times in results for v in times]
    assert len(latencies) == 48
    return dict(seconds=elapsed, affected=len(latencies), per_second=len(latencies)/elapsed,
                p50_ms=statistics.median(latencies)/1e6, max_ms=max(latencies)/1e6, latency_ns=latencies)

def populate(seed):
    seed.mkdir()
    p,w = boot(programs["base"], seed, "seed")
    try:
        run(w,"SET CONFIG runtime.result_cache.enabled = false")
        run(w,"CREATE DOCUMENT d")
        run(w,"CREATE INDEX d_id ON d (id) USING HASH")
        for start,n in ranges:
            for i in range(start,start+n,500):
                run(w,"INSERT INTO d DOCUMENT VALUES "+",".join(doc(j) for j in range(i,i+500)))
            print("SEEDED",start,n,flush=True)
        for i,key in enumerate(warm,1):
            affected(w.query(increment(key)),1)
            if i%10000 == 0: print("WARM",i,flush=True)
        check(w,"seed",expected,False)
        checkpoint()
    finally: stop(p,w)
    p,w = boot(programs["base"], seed, "seed-reopen")
    try: check(w,"seed-reopen",expected,True)
    finally: stop(p,w)

def digest(db):
    h = hashlib.sha256()
    for f in sorted(db.rglob("*")):
        if f.is_file():
            h.update(str(f.relative_to(db)).encode())
            with f.open("rb") as stream:
                h.update(hashlib.file_digest(stream,"sha256").digest())
    return h.hexdigest()

with tempfile.TemporaryDirectory(prefix="docs-",dir=Path.cwd()) as root:
    out = Path(root)
    for label, exe in programs.items():
        controls(exe, label, out/(label+"-controls"))
    seed = out/"seed"
    populate(seed)
    original = digest(seed)
    print("SEED",original,"KEYS",flat,flush=True)
    passed = 0
    for pair,clients in enumerate([1,8,8,1]):
        order = ["base","change"] if pair < 2 else ["change","base"]
        for label in order:
            name = f"{pair}-{clients}-{label}"
            exe = programs[label]
            with tempfile.TemporaryDirectory(dir=out) as tmp:
                db = Path(tmp)/"db"
                shutil.copytree(seed,db)
                assert digest(db) == original
                p,w = boot(exe,db,name)
                try:
                    run(w,"SET CONFIG runtime.result_cache.enabled = false")
                    check(w,name+"-before",expected,False)
                    result = measure(clients)
                    check(w,name+"-live",final,True)
                finally: stop(p,w)
                p,w = boot(exe,db,name+"-reopen")
                try: check(w,name+"-reopen",final,True)
                finally: stop(p,w)
                print("RESULT",json.dumps(dict(pair=pair,clients=clients,program=label,**result)),flush=True)
                passed += 1
    assert passed == 8
    print("ALL PASSED", passed, flush=True)
