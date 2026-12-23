# load.py PID WIRE_PORT HTTP_PORT OUT PHASE...     PHASE = batch:ROWS | single:ROWS | update:ROWS | docs:ROWS   (docs = batches of 100 documents; 32 connections, 8 processes, same table and rows as the m14 test)
# Measures from outside: rows per second (whole phase and each 0.5 s), waits, CPU time per row of the server and of each kind of thread, the server's metrics before and after.
import collections, hashlib, json, multiprocessing as mp, os, socket, struct, sys, threading, time, urllib.request
PID, WIRE, HTTP, OUT = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
PROCS, THREADS, BATCH = 8, 4, 100
MAGIC, MINOR, KIND_RESULT = 0xFE, 1, 2
PAYLOAD = hashlib.shake_256(b"m14_bw_payload").hexdigest(128)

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
def row(i): return f"({i},{i % 20},{i * 37 % 10000},'{PAYLOAD}')"

def doc(i): return "(" + json.dumps({"doc_id": i, "region": ("eu", "us", "ap", "sa")[i % 4], "tier": "vip" if i % 20 == 0 else "std", "score": i % 1000, "amount": round(10 + i * 37 % 500 * 0.25, 2), "active": i % 10 != 0, "tags": ["cloud", "edge", f"g{i % 8}"],
    "profile": {"name": f"customer {i}", "address": {"city": f"city {i % 50}", "zip": 10000 + i % 9000}, "level": i % 7}, "note": PAYLOAD[:150]}, separators=(",", ":")) + ")"

def worker(kind, first, rows, k, ready, go, q):
    per = BATCH if kind in ("batch", "docs") else 1
    jobs = [[] for _ in range(THREADS)]
    for j, start in enumerate(range(first, first + rows, per)):
        if j % (PROCS * THREADS) // THREADS == k:
            if kind == "update":  # one row by its key, spread over the table without repeating
                jobs[j % THREADS].append(frame(f"UPDATE m14_orders SET amount = amount + 1 WHERE id = {(start - first) * 7919 % (first - 1) + 1}")); continue
            if kind == "docs": jobs[j % THREADS].append(frame("INSERT INTO m14_docs DOCUMENT VALUES " + ",".join(doc(i) for i in range(start, start + per)))); continue
            jobs[j % THREADS].append(frame("INSERT INTO m14_orders (id, tenant_id, amount, payload) VALUES " + ",".join(row(i) for i in range(start, start + per))))
    conns = [Wire() for _ in jobs]; out = []
    def run(c, frames):
        mine = []
        for f in frames:
            t = time.time(); c.query(f); mine.append((time.time(), time.time() - t))
        out.extend(mine)
    ts = [threading.Thread(target=run, args=x) for x in zip(conns, jobs)]
    ready.release(); go.wait()
    for t in ts: t.start()
    for t in ts: t.join()
    q.put(out)

def threads():
    c = collections.Counter()
    if not os.path.isdir(f"/proc/{PID}/task"): return c
    for t in os.listdir(f"/proc/{PID}/task"):
        try:
            s = open(f"/proc/{PID}/task/{t}/stat").read(); name = s[s.index("(") + 1:s.rindex(")")]; f = s[s.rindex(")") + 2:].split()
            c[name.rstrip("0123456789-")] += (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
        except OSError: pass
    return c
def metrics():
    m = {}
    for l in urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=30).read().decode().splitlines():
        if l and l[0] != "#":
            k, _, v = l.rpartition(" ")
            try: m[k] = float(v)
            except ValueError: pass
    return m

if __name__ == "__main__":
    w = Wire(); state = OUT + ".next"
    if not os.path.exists(state):
        w.query(frame("CREATE TABLE m14_orders (id INT PRIMARY KEY, tenant_id INT, amount INT, payload TEXT)")); w.query(frame("CREATE DOCUMENT m14_docs")); w.query(frame("SET CONFIG runtime.result_cache.enabled = false")); nxt = 1
    else: nxt = int(open(state).read())
    for phase in sys.argv[5:]:
        kind, rows = phase.split(":"); rows = int(rows)
        ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue()
        ps = [mp.Process(target=worker, args=(kind, nxt, rows, k, ready, go, q)) for k in range(PROCS)]
        for p in ps: p.start()
        for p in ps: ready.acquire()
        m0, c0 = metrics(), threads(); t0 = time.time(); print(f"GO {phase} {t0:.3f}", flush=True); go.set()
        done = [x for _ in ps for x in q.get()]; end = max(t for t, _ in done); c1 = threads(); m1 = metrics()
        for p in ps: p.join()
        per = BATCH if kind in ("batch", "docs") else 1; lat = sorted(d for _, d in done); n = len(lat)
        buckets = collections.Counter(int((t - t0) / 0.5) for t, _ in done)
        cpu = {k: round((c1[k] - c0[k]) * 1e6 / rows, 2) for k in c1 if c1[k] - c0[k] > 0.005}
        r = {"phase": phase, "first_row": nxt, "rows_per_s": round(rows / (end - t0)), "seconds": round(end - t0, 2), "wait_ms": {"p50": round(lat[n // 2] * 1e3, 2), "p95": round(lat[int(n * .95)] * 1e3, 1), "p99": round(lat[int(n * .99)] * 1e3, 1), "max": round(lat[-1] * 1e3, 1)},
             "cpu_us_per_row": round(sum(cpu.values()), 2), "cpus_used": round(sum(c1.values()) - sum(c0.values()), 2) / (end - t0), "cpu_by_thread": dict(sorted(cpu.items(), key=lambda x: -x[1])),
             "rows_each_half_second": [buckets[i] * per for i in range(max(buckets) + 1)], "metrics": {k: round(m1[k] - m0.get(k, 0), 3) for k in m1 if m1[k] != m0.get(k, 0)}}
        nxt += rows * (kind != "update" and kind != "docs"); open(state, "w").write(str(nxt)); open(OUT, "a").write(json.dumps(r) + "\n")
        print(json.dumps({k: v for k, v in r.items() if k != "metrics"}), flush=True)
    print("rows expected", nxt - 1, "found", w.query(frame("SELECT COUNT(*) AS c FROM m14_orders"))[-200:].decode())
