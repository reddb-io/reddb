# once.py PID WIRE_PORT OUT PHASE...   Writes of every kind over RedWire against a running server. PHASE = kind:operations:clients. An operation is one row, vector, key or node.
# vec100 (BEGIN, 7 INSERTs, COMMIT), doc100, tab100, node100 (one INSERT with 100), upd100 (one UPDATE of 100 rows by key), tab1, doc1, kv1, node1 (one per statement)
# 100 rows in four ways, for vec100 (vectors, texts and metadata as binary parameters), tab100 and doc100 (SQL text): p = BEGIN, 7 INSERTs, COMMIT; q = one INSERT; b = BEGIN, one INSERT, COMMIT; s = 7 INSERTs without BEGIN
import json, multiprocessing as mp, os, re, struct, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); PID, PORT, OUT = sys.argv[1:4]; PHASES = sys.argv[4:]; sys.argv = ["vload.py", PID, PORT, "0", OUT]; import vload
one = {"tab": lambda i: f"({i}, 'customer {i}', {i % 50}, {i * 7 % 1000 / 10})", "node": lambda i: f"('Host', 'host-{i}', '10.0.{i // 250 % 250}.{i % 250}')",
  "doc": lambda i: "(" + json.dumps({"id": i, "name": f"customer {i}", "city": f"city {i % 50}", "tags": ["a", "b"], "address": {"street": f"street {i % 900}", "zip": str(10000 + i % 9000)}, "total": i * 7 % 1000 / 10}) + ")"}
head = {"tab": "INSERT INTO t (id, name, grp, total) VALUES ", "doc": "INSERT INTO d DOCUMENT VALUES ", "node": "INSERT INTO g NODE (label, name, ip) VALUES "}
def text(v): v = v.encode(); return b"" + struct.pack("<I", len(v)) + v
def param_insert(ids):
    ids = list(ids); out = []; sql = vload.INS + ",".join(f"(${3 * k + 1}, ${3 * k + 2}, ${3 * k + 3})" for k in range(len(ids)))
    for i in ids: v = json.loads(vload.vec(i)); out.append(b"" + struct.pack(f"<I{len(v)}f", len(v), *v) + text(f"v_{i}") + text(json.dumps({"category": f"cat_{i % 8}", "tier": i % 4, "pct": i * 37 % 100}, separators=(",", ":"))))
    return sql, 3 * len(ids), b"".join(out)
def ask(c, s):
    if isinstance(s, str): return c.ask(s)
    sql, n, body = s; b = sql.encode(); c.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", n) + body); kind, got = c.recv()
    if kind != 2 or b'"ok":false' in got[:200]: raise RuntimeError(got[:300])
    return got
WAYS = {"p": (True, 16), "q": (False, 100), "b": (True, 100), "s": (False, 16)}
def jobs(kind, a, b, rows):
    if kind[0] in WAYS and kind[1:] in ("vec100", "tab100", "doc100"):
        begin, n = WAYS[kind[0]]; put = param_insert if kind[1:] == "vec100" else lambda ids: head[kind[1:4]] + ",".join(map(one[kind[1:4]], ids)); out = []
        for x in range(a, b, 100): j = [put(range(i, min(i + n, x + 100))) for i in range(x, x + 100, n)]; out.append(["BEGIN"] + j + ["COMMIT"] if begin else j)
        return out
    if kind == "vec100": return [["BEGIN"] + [vload.INS + ",".join(map(vload.row, range(i, min(i + 16, s + 100)))) for i in range(s, s + 100, 16)] + ["COMMIT"] for s in range(a, b, 100)]
    if kind == "upd100": return [["UPDATE t SET total = total + 1 WHERE id IN (" + ",".join(str(i % rows) for i in range(s, s + 100)) + ")"] for s in range(a, b, 100)]
    if kind == "kv1": return [[f"KV PUT s.k{i} = 'value {i}'"] for i in range(a, b)]
    name = kind.rstrip("01"); n = 100 if kind.endswith("100") else 1; return [[head[name] + ",".join(map(one[name], range(s, s + n)))] for s in range(a, b, n)]
def work(kind, a, b, rows, ready, go, q):
    os.sched_setaffinity(0, range(2, os.cpu_count())) if hasattr(os, "sched_setaffinity") else None
    todo = jobs(kind, a, b, rows); c = vload.Wire(); ready.release(); go.wait(); took = []
    for j in todo:
        t = time.time()
        try: [ask(c, s) for s in j]
        except Exception as e: q.put((repr(e), 0)); return
        took.append(time.time() - t)
    q.put((took, time.time()))
if __name__ == "__main__":
    w = vload.Wire()
    for s in ("SET CONFIG runtime.result_cache.enabled = false", "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, grp INTEGER, total FLOAT)", "CREATE DOCUMENT d", "CREATE VECTOR v DIM 128 METRIC cosine"): w.ask(s)
    at = {}
    for phase in PHASES:
        kind, n, clients = phase.split(":"); n, clients = int(n), int(clients); m = kind.rstrip("01"); m = m[1:] if m[0] in WAYS and m[1:] in ("vec", "tab", "doc") else m; a = 0 if kind == "upd100" else at.get(m, 0); at[m] = a + n
        ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); step = n // clients
        ps = [mp.Process(target=work, args=(kind, a + k * step, a + (k + 1) * step, at.get("tab", 1), ready, go, q)) for k in range(clients)]; [p.start() for p in ps]
        for p in ps:
            if not ready.acquire(timeout=120): raise SystemExit(phase + ": a client did not start")
        perf = None
        if os.environ.get("PERF_PHASE") == phase:
            perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F", "997", "--call-graph", "fp", "-p", PID, "-o", os.environ["PERF_OUT"], "--", "sleep", "300"], stderr=subprocess.DEVNULL); time.sleep(1.5)
        c0 = vload.cpu() if os.name != "nt" else 0; t0 = time.time(); go.set(); got = [q.get(timeout=1200) for _ in ps]
        if perf: subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); perf.wait()
        for t, _ in got:
            if isinstance(t, str): raise SystemExit(phase + ': ' + t[:400])
        end = max(e for _, e in got); c1 = vload.cpu() if os.name != "nt" else 0; [p.join() for p in ps]
        lat = sorted(x for t, _ in got for x in t); r = {"phase": phase, "per_s": round(n / (end - t0)), "cpu_us_per_op": round((c1 - c0) * 1e6 / n, 1), "ms": {"p50": round(lat[len(lat) // 2] * 1e3, 2), "p99": round(lat[len(lat) * 99 // 100] * 1e3, 1), "max": round(lat[-1] * 1e3, 1)}}
        open(OUT, "a").write(json.dumps(r) + "\n"); print(json.dumps(r), flush=True)
        if os.environ.get("CHECKPOINT_EACH_PHASE"):
            import http.client
            conn = http.client.HTTPConnection("127.0.0.1", 15900, timeout=180)
            save_start = time.monotonic()
            conn.request("POST", "/checkpoint")
            reply = conn.getresponse()
            data = reply.read()
            conn.close()
            save_ms = (time.monotonic() - save_start) * 1000
            if reply.status != 200 or b'"ok":false' in data[:200]:
                raise RuntimeError((reply.status, data[:200]))
            write_ms = (end - t0) * 1000
            row = dict(phase=phase, write_ms=write_ms, save_ms=save_ms, total_ms=write_ms+save_ms)
            with open(OUT + ".saves", "a") as f:
                print(json.dumps(row), file=f)
            print("saved", row, flush=True)
    for s, what in (("SELECT COUNT(*) AS n FROM t", "tab"), ("SELECT COUNT(*) AS n FROM d", "doc"), ("SELECT COUNT(*) AS n FROM g", "node"), ("SELECT COUNT(*) AS n FROM v", "vec")):
        if what in at:
            n = int(re.search(rb'"n":\s*(\d+)', w.ask(s)).group(1)); print(what, "expected", at[what], "found", n)
            if n != at[what]: raise SystemExit("WRONG COUNT of " + what)
