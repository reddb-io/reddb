"""Single-row INSERTs and UPDATEs, tables and documents, 1 and 8 clients: programs in turn. Loopback, made-up data, Linux only.
usage: pair.py <seconds per phase> <passes> NAME=PROGRAM NAME=PROGRAM ...   The order turns round after each pass."""
import json, multiprocessing as mp, os, random, re, shutil, statistics as st, subprocess, sys, time
SECS, PASSES, PROGRAMS = float(sys.argv[1]), int(sys.argv[2]), [a.split("=", 1) for a in sys.argv[3:]]
WIRE, HTTP, ROWS = 55798, 55796, 100_000
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
W = os.path.abspath("wpair"); ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
PAD = "x" * 150
def start(red):
    log = open(os.path.join(W, "log"), "ab")
    p = subprocess.Popen([red, "server", "--path", os.path.join(W, "db", "data.rdb"), "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: raise SystemExit("server stopped: " + open(log.name).read()[-2000:])
        try: return p, Wire()
        except (OSError, EOFError): time.sleep(.25)
    raise SystemExit("server did not answer")
def row(i): return f"({i}, 0, '{PAD}')"
def doc(i): return "(" + json.dumps(dict(id=i, n=0, region=("eu", "us")[i % 2], tags=["a", f"g{i % 8}"], profile=dict(org=f"org{i % 50}", prefs=dict(theme="dark", level=i % 7)), note=PAD), separators=(",", ":")) + ")"
KINDS = {"table": ("INSERT INTO t (id, n, pad) VALUES ", row, "t"), "documents": ("INSERT INTO d DOCUMENT VALUES ", doc, "d")}
def number(w, sql): return int(float(re.findall(r'"x":\s*(-?[0-9.e+]+)', w.query(frame(sql)).decode(errors="replace"))[-1]))
def cpu(p): f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def client(k, clients, kind, what, first, ready, go, q):
    head, make, name = KINDS[kind]; w = Wire(); out = []; bad = {}; i = 0; rnd = random.Random(first * 10 + k); ready.release(); go.wait(); end = time.time() + SECS
    while True:
        t = time.time()
        if t >= end: break
        s = f"UPDATE {name} SET n = n + 1 WHERE id = {rnd.randrange(ROWS)}" if what == "update" else head + make(first + i * clients + k)
        i += 1
        try: w.query(frame(s)); out.append(time.time() - t)
        except RuntimeError as e: bad[str(e)[:200]] = bad.get(str(e)[:200], 0) + 1
    q.put((out, bad))
table = {}
for turn in range(PASSES):
    for name, red in (PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]):
        shutil.rmtree(W, True); os.makedirs(os.path.join(W, "db")); p, w = start(red)
        w.query(frame("SET CONFIG runtime.result_cache.enabled = false")); w.query(frame("CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)")); w.query(frame("CREATE DOCUMENT d")); w.query(frame("CREATE INDEX d_id ON d (id) USING HASH"))
        for kind, (head, make, _) in KINDS.items():
            for s in range(0, ROWS, 500): w.query(frame(head + ",".join(make(i) for i in range(s, s + 500))))
        time.sleep(10); first = {k: 10_000_000 for k in KINDS}; counts = {k: [ROWS, 0] for k in KINDS}
        for kind in KINDS:
            for what in ("insert", "update"):
                for clients in (1, 8):
                    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue()
                    ps = [mp.Process(target=client, args=(k, clients, kind, what, first[kind], ready, go, q)) for k in range(clients)]; [x.start() for x in ps]; [ready.acquire() for _ in ps]
                    c = cpu(p); go.set(); got = [q.get() for _ in ps]; [x.join() for x in ps]; c = cpu(p) - c
                    v = sorted(x for o, _ in got for x in o); n = len(v); first[kind] += 10_000_000; counts[kind][what == "update"] += n
                    r = dict(program=name, turn=turn, kind=kind, what=what, clients=clients, per_s=round(n / SECS), cpu_us=round(c / max(n, 1) * 1e6, 1), p50_ms=round(v[n // 2] * 1e3, 2), p99_ms=round(v[n * 99 // 100] * 1e3, 2), max_ms=round(v[-1] * 1e3), errors={m: b for _, e in got for m, b in e.items()})
                    print(json.dumps(r), flush=True); table.setdefault((kind, what, clients), {}).setdefault(name, []).append(r)
        for kind, (_, _, t) in KINDS.items():
            have = [number(w, f"SELECT COUNT(*) AS x FROM {t}"), number(w, f"SELECT SUM(n) AS x FROM {t}")]; print("RIGHT" if have == counts[kind] else f"WRONG {have} {counts[kind]}", name, kind, flush=True)
        p.kill(); p.wait()
print("\nmedians: " + " -> ".join(n for n, _ in PROGRAMS)); base = "fixed" if "fixed" in dict(PROGRAMS) else PROGRAMS[0][0]
for key, by in table.items():
    m = {n: {k: st.median(r[k] for r in rs) for k in ("per_s", "cpu_us", "p99_ms", "max_ms")} for n, rs in by.items()}
    print("MEDIAN", *key, " | ".join(f"{n}: {x['per_s']:.0f}/s ({(x['per_s'] / m[base]['per_s'] - 1) * 100:+.1f}%), cpu {x['cpu_us']:.0f}, p99 {x['p99_ms']:.1f}, max {x['max_ms']:.0f}" for n, x in m.items()), flush=True)
