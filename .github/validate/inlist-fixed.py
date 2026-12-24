# inlist.py PID WIRE_PORT OUT ROWS SECONDS   UPDATE ... WHERE column IN (n values) with 1 and 8 clients, over RedWire (B-756). One line per case: statements per second, p50.
# EQUAL=25000: the same number of changed rows for each version (instead of the same time), so that both take the same number of checkpoints.
# inlist.py check PORT   After a kill and a restart: the sum of n equals the rows that the statements reported.
import json, multiprocessing as mp, os, random, re, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); ARGS = sys.argv[1:]
sys.argv = ["vload.py", ARGS[0] if ARGS[0].isdigit() else "0", ARGS[1], "0", "x"]; import vload
VALUE = {"num": lambda i: str(i), "email": lambda i: f"'mail-{i}'", "name": lambda i: f"'name-{i}'"}
def one(w, sql): return int(re.search(rb'"n":\s*(-?\d+)', w.ask(sql)).group(1))
def work(column, size, rows, k, clients, seconds, ready, go, q):
    os.sched_setaffinity(0, range(2, os.cpu_count())) if hasattr(os, "sched_setaffinity") else None
    c = vload.Wire(); r = random.Random(k * 97 + size); ready.release(); go.wait(); end = time.time() + seconds; took = []; changed = 0; most = int(os.environ.get('EQUAL', 0)) // size // clients or 1e9; end += 3000 * (most < 1e9)
    try:
        while time.time() < end and len(took) < most:
            keys = [r.randrange(rows // clients) * clients + k for _ in range(size)]; sql = f"UPDATE t SET n = n + 1 WHERE {column} IN ({','.join(map(VALUE[column], keys))})"
            t = time.time(); b = c.ask(sql); took.append(time.time() - t); changed += len(set(keys))
        q.put((took, changed, None))
    except Exception as e: q.put((took, changed, repr(e)[:300]))
if __name__ == "__main__":
    w = vload.Wire(); w.ask("SET CONFIG runtime.result_cache.enabled = false")
    if ARGS[0] == "check":
        want = int(open("inlist-sum.txt").read()); got = one(w, "SELECT SUM(n) AS n FROM t"); before = got
        print("after the kill: sum", got, "expected", want, "OK" if got == want else "WRONG")
        w.ask("UPDATE t SET n = n + 1 WHERE num IN (1, 2, 3, 3, -5)"); got = one(w, "SELECT SUM(n) AS n FROM t"); print("one more UPDATE of 3 rows:", got - before, "OK" if got - before == 3 else "WRONG")
        sys.exit(0 if got == want + 3 else 1)
    OUT, rows, seconds = ARGS[2], int(ARGS[3]), float(ARGS[4])
    for s in ("CREATE TABLE t (num INTEGER PRIMARY KEY, email TEXT, name TEXT, n INTEGER)", "CREATE UNIQUE INDEX by_email ON t (email) USING HASH", "CREATE INDEX by_name ON t (name) USING BTREE"): w.ask(s)
    for a in range(0, rows, 500): w.ask("INSERT INTO t (num, email, name, n) VALUES " + ",".join(f"({i},'mail-{i}','name-{i}',0)" for i in range(a, min(a + 500, rows))))
    time.sleep(8); total = 0
    for column in ("num", "email", "name"):
        for size in (1, 10, 100, 1000):
            for clients in (1, 8):
                if column != "num" and (size in (1, 1000) or clients == 8): continue
                if "EQUAL" in os.environ and f"{column}:{size}:{clients}" != "num:10:8": continue
                ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=work, args=(column, size, rows, k, clients, seconds, ready, go, q)) for k in range(clients)]; [p.start() for p in ps]
                for p in ps:
                    if not ready.acquire(timeout=120): raise SystemExit("a client did not start")
                t0 = time.time(); go.set(); got = [q.get(timeout=3300) for _ in ps]; took = time.time() - t0; [p.join() for p in ps]; total += sum(g[1] for g in got)
                for g in got:
                    if g[2]: raise SystemExit(f"{column} {size} {clients}: {g[2]}")
                assert all(len(g[0]) == 312 for g in got), got[0][1]
                lat = sorted(x for g in got for x in g[0]); r = {"phase": f"{column}:{rows}:{size}:{clients}", "per_s": round(len(lat) / took, 1), "cpu_us_per_op": 0, "ms": {"p50": round(lat[len(lat) // 2] * 1e3, 2), "p99": round(lat[len(lat) * 99 // 100] * 1e3), "max": round(lat[-1] * 1e3), "n": len(lat)}}
                open(OUT, "a").write(json.dumps(r) + "\n"); print(json.dumps(r), flush=True)
    got = one(w, "SELECT SUM(n) AS n FROM t"); print("sum", got, "expected", total, "OK" if got == total else "WRONG"); open("inlist-sum.txt", "w").write(str(total)); sys.exit(0 if got == total else 1)
