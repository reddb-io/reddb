# vparam.py WIRE_PORT ROUNDS SECONDS   The same vector searches with their values in the SQL text and as binary parameters, in turn, on one server (B-766): searches per second, p50, 1 and 8 clients.
import multiprocessing as mp, os, statistics as st, struct, sys, time, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); PORT, ROUNDS, SECONDS = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]); sys.argv = ["vload.py", "0", PORT, "0", "x"]; import vload
def text(v): v = v.encode(); return bytes([4]) + struct.pack("<I", len(v)) + v
def work(way, clients, k, ready, go, q):
    os.sched_setaffinity(0, range(2, os.cpu_count())); c = vload.Wire(); todo = []
    for j in range(100):
        v = vload.vec((j + k * 13) % 100, 2)
        for cond in ("", " WHERE category = "):
            pass
        cond = " WHERE category = " if way.endswith("+filter") else ""
        if way.startswith("text"): sql, n, body = f"VECTOR SEARCH v SIMILAR TO {v}" + (cond + "'cat_3'" if cond else "") + " LIMIT 10", 0, b""
        else: x = json.loads(v); sql, n, body = "VECTOR SEARCH v SIMILAR TO $1" + (cond + "$2" if cond else "") + " LIMIT 10", 1 + bool(cond), bytes([6]) + struct.pack(f"<I{len(x)}f", len(x), *x) + (text("cat_3") if cond else b"")
        b = sql.encode(); todo.append(struct.pack("<I", len(b)) + b + struct.pack("<I", n) + body)
    ready.release(); go.wait(); end = time.time() + SECONDS; took = []; i = 0
    while time.time() < end:
        t = time.time(); c.send(0x28, todo[i % 100]); kind, b = c.recv(); took.append(time.time() - t); i += 1
        if kind != 2 or b.count(b'"content"') < 10: q.put(repr(b[:300])); return
    q.put(took)
if __name__ == "__main__":
    w = vload.Wire(); w.ask("SET CONFIG runtime.result_cache.enabled = false"); w.ask("CREATE VECTOR v DIM 128 METRIC cosine")
    for a in range(0, 10000, 20): w.ask(vload.INS + ",".join(map(vload.row, range(a, a + 20))))
    time.sleep(3); got = {}
    for r in range(ROUNDS):
        for clients in (1, 8):
            for tail in ("", "+filter"):
                for way in (("text", "param") if r % 2 == 0 else ("param", "text")):
                    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=work, args=(way + tail, clients, k, ready, go, q)) for k in range(clients)]; [p.start() for p in ps]; [ready.acquire(timeout=60) for _ in ps]; go.set(); out = [q.get(timeout=120) for _ in ps]; [p.join() for p in ps]
                    if any(isinstance(x, str) for x in out): raise SystemExit([x for x in out if isinstance(x, str)][0])
                    lat = sorted(x for o in out for x in o); got.setdefault((clients, tail, way), []).append((len(lat) / SECONDS, lat[len(lat) // 2] * 1e3))
    print("clients filter   text/s  param/s   change | p50 text  param | each round")
    for c in (1, 8):
        for t in ("", "+filter"):
            a, b = got[c, t, "text"], got[c, t, "param"]; m = [[st.median(x[i] for x in y) for i in (0, 1)] for y in (a, b)]
            print(f"{c:7} {'yes' if t else 'no':6} {m[0][0]:8.0f} {m[1][0]:8.0f} {(m[1][0] / m[0][0] - 1) * 100:+7.1f}% | {m[0][1]:8.2f} {m[1][1]:6.2f} | " + " ".join(f"{(y[0] / x[0] - 1) * 100:+.0f}" for x, y in zip(a, b)))
