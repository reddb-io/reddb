# vload.py PID WIRE_PORT HTTP_PORT OUT PHASE...   Vector work against a running server, over RedWire (w) or HTTP (h). PHASE = kind:amount:clients
# kinds: single, stmt20 (20 per statement), txn100 (BEGIN, statements of 16, COMMIT, as in the vector suite), searchw, exactw, filterw, keep1w, keep10w, keep90w (share of rows that pass), bothw (two conditions), searchh, exacth (amount = seconds)
# From outside: operations per second, waits, CPU time per operation of the server, by kind of thread, and what it wrote.
import collections, http.client, json, multiprocessing as mp, os, random, socket, struct, sys, threading, time
PID, WIRE, HTTP, OUT = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
DIM = 128
class Wire:
    def __init__(self):
        self.n = 0; self.s = socket.create_connection(("127.0.0.1", WIRE), timeout=120); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode()); self.recv()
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
    def ask(self, sql):
        b = sql.encode(); self.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0)); kind, body = self.recv()
        if kind != 2 or b'"ok":false' in body[:200]: raise RuntimeError(body[:300])
        return body
class Http:
    def __init__(self): self.c = http.client.HTTPConnection("127.0.0.1", HTTP, timeout=120); self.c.connect(); self.c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    def ask(self, sql):
        self.c.request("POST", "/query", json.dumps({"query": sql}), {"content-type": "application/json"}); r = self.c.getresponse(); b = r.read()
        if r.status != 200: raise RuntimeError(b[:300])
        return b
CLUSTERS = os.environ.get("VEC") == "suite"  # 16 groups of near vectors, as in the vector suite; without it, independent random numbers
def vec(i, seed=1):
    if CLUSTERS:
        i += (seed - 1) * 1_000_013; m = (1 << 64) - 1; x = ((i + 1) * 6364136223846793005 + 1442695040888963407) & m; raw = []
        for d in range(DIM):
            x = (x * 6364136223846793005 + 1442695040888963407) & m; raw.append((1.6 if d % 16 == i % 16 else -.12) + .35 * ((x >> 33) % 2001 / 1000 - 1))
        n = sum(v * v for v in raw) ** .5; return "[" + ",".join(f"{v / n:.5f}" for v in raw) + "]"
    r = random.Random(seed * 1_000_003 + i); return "[" + ",".join(f"{r.gauss(0, 1):.4f}" for _ in range(DIM)) + "]"
def row(i): return f"({vec(i)}, 'v_{i}', '" + json.dumps({"category": f"cat_{i % 8}", "tier": i % 4, "pct": i * 37 % 100}, separators=(",", ":")) + "')"
FILTERS = {"keep1": " WHERE pct = 3", "keep10": " WHERE pct < 10", "keep90": " WHERE pct >= 10", "both": " WHERE category = 'cat_3' AND tier = 3"}
INS = "INSERT INTO v VECTOR (embedding, content, metadata) VALUES "
def worker(kind, first, amount, k, clients, ready, go, q):
    if "CLIENT_CPUS" in os.environ: os.sched_setaffinity(0, {int(x) for x in os.environ["CLIENT_CPUS"].split(",")})
    else: os.sched_setaffinity(0, range(int(os.environ.get("SERVER_CPUS", 2)), os.cpu_count()))
    jobs, seconds = [], None
    if kind == "single": jobs = [[INS + row(i)] for i in range(first + k, first + amount, clients)]
    elif kind == "stmt20": jobs = [[INS + ",".join(row(i) for i in range(s, s + 20))] for s in range(first + k * 20, first + amount, clients * 20)]
    elif kind == "txn100": jobs = [["BEGIN"] + [INS + ",".join(row(i) for i in range(a, min(a + 16, s + 100))) for a in range(s, s + 100, 16)] + ["COMMIT"] for s in range(first + k * 100, first + amount, clients * 100)]
    elif kind == "firstw": jobs = [[f"VECTOR SEARCH v SIMILAR TO {vec(0, 2)} LIMIT 10"]]
    elif kind == "nullw": seconds = amount; jobs = [["SELECT 1"]]
    else:
        seconds = amount; tail = {"search": "", "exact": " MODE EXACT", "approx": " MODE APPROXIMATE", "afilter": " WHERE category = 'cat_3' MODE APPROXIMATE", "filter": " WHERE category = 'cat_3'", **FILTERS}[kind[:-1]]
        jobs = [[f"VECTOR SEARCH v SIMILAR TO {vec((j + k * 13) % 100, 2)}{tail} LIMIT 10"] for j in range(100)]
    c = Http() if kind[-1] == "h" else Wire(); took = []
    ready.release(); go.wait(); end = time.time() + (seconds or 1e9); i = 0
    while i < len(jobs) or seconds:
        t = time.time()
        if t > end: break
        for sql in jobs[i % len(jobs)]: b = c.ask(sql)
        if seconds and kind != "nullw" and b.count(b'"content"') < 10: raise RuntimeError(b[:400])
        took.append(time.time() - t); i += 1
    q.put((took, time.time()))
def threads():
    c = collections.Counter()
    for t in os.listdir(f"/proc/{PID}/task"):
        try:
            s = open(f"/proc/{PID}/task/{t}/stat").read(); f = s[s.rindex(")") + 2:].split()
            c[s[s.index("(") + 1:s.rindex(")")].rstrip("0123456789-")] += (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
        except OSError: pass
    return c
def states(stop, found):  # What each server thread does, looked at every 10 ms: R runs or wants to, D waits for the disk, S for anything else (wchan says for what).
    while not stop.wait(.01):
        for t in os.listdir(f"/proc/{PID}/task"):
            try:
                s = open(f"/proc/{PID}/task/{t}/stat").read(); name = s[s.index("(") + 1:s.rindex(")")].rstrip("0123456789-"); st = s[s.rindex(")") + 2]
                try: why = open(f"/proc/{PID}/task/{t}/wchan").read() if st != "R" else ""
                except OSError: why = "?"
                found[f"{name} {st} {why}"] += 1
            except OSError: pass
        found["looks"] += 1
def cpu(): s = open(f"/proc/{PID}/stat").read(); f = s[s.rindex(")") + 2:].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def written(): return int([l for l in open(f"/proc/{PID}/io") if l.startswith("write_bytes")][0].split()[1])
if __name__ == "__main__":
    w = Wire(); state = OUT + ".next"
    if not os.path.exists(state): w.ask("SET CONFIG runtime.result_cache.enabled = false"); w.ask(f"CREATE VECTOR v DIM {DIM} METRIC cosine"); nxt = 0
    else: nxt = int(open(state).read())
    for phase in sys.argv[5:]:
        kind, amount, clients = phase.split(":"); amount, clients = int(amount), int(clients)
        ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue()
        ps = [mp.Process(target=worker, args=(kind, nxt, amount, k, clients, ready, go, q)) for k in range(clients)]
        for p in ps: p.start()
        for p in ps:
            if not ready.acquire(timeout=120): raise SystemExit(f"{phase}: a client did not start")
        c0, u0, w0, t0 = threads(), cpu(), written(), time.time(); halt, seen = threading.Event(), collections.Counter()
        if os.environ.get("STATES"): threading.Thread(target=states, args=(halt, seen), daemon=True).start()
        go.set()
        got = [q.get(timeout=300) for _ in ps]; end = max(e for _, e in got); c1, u1, w1 = threads(), cpu(), written(); halt.set()
        for p in ps: p.join()
        lat = sorted(x for t, _ in got for x in t); n = len(lat); writes = kind in ("single", "stmt20", "txn100"); ops = amount if writes else n
        r = {"phase": phase, "had": nxt, "per_s": round(ops / (end - t0)), "ms": {"p50": round(lat[n // 2] * 1e3, 2), "p99": round(lat[int(n * .99)] * 1e3, 2), "max": round(lat[-1] * 1e3, 1)}, "cpu_us_per_op": round((u1 - u0) * 1e6 / ops, 1), "cpus": round((u1 - u0) / (end - t0), 2),
             "written_bytes_per_op": round((w1 - w0) / ops), "ops": ops, "by_thread": {k: round((c1[k] - c0[k]) * 1e6 / ops, 1) for k in c1 if c1[k] - c0[k] > .02}}
        if seen["looks"]: r["states"] = {k: round(v / seen["looks"], 2) for k, v in seen.most_common(24) if k != "looks"}
        nxt += amount * writes; open(state, "w").write(str(nxt)); open(OUT, "a").write(json.dumps(r) + "\n"); print(json.dumps(r), flush=True)
