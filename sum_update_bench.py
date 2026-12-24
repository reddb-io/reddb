# python3 sum_update_bench.py NEW_FOLDER ROWS NAME=RED [NAME=RED ...]
# B-744: sums and UPDATEs that calculate, before and after. All servers are open, the calls go by turns.
import http.client, json, os, statistics, subprocess, sys, threading, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); N = int(sys.argv[2]); os.makedirs(OUT); S = {}; L = threading.local()
def query(port, sql):
    links = L.__dict__.setdefault("links", {}); c = links.get(port) or links.setdefault(port, http.client.HTTPConnection("127.0.0.1", port, timeout=600))
    c.request("POST", "/query", json.dumps({"query": sql}), {"content-type": "application/json"}); a = c.getresponse(); raw = a.read()
    if a.status != 200: raise RuntimeError(f"{sql[:80]}: {a.status} {raw[:300]}")
    return raw
def rows(raw): return [r["values"] for r in json.loads(raw)["result"]["records"]]
for k, (name, red) in enumerate(x.split("=", 1) for x in sys.argv[3:]):
    port = 47200 + 10 * k; env = {a: b for a, b in os.environ.items() if not a.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--path", f"{OUT}/{name}.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", "--http-handler-timeout-ms", "600000"], env=env, stdin=subprocess.DEVNULL, stdout=open(f"{OUT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        try: urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5); break
        except Exception:
            if p.poll() is not None: sys.exit(open(f"{OUT}/{name}.log").read()[-2000:])
            time.sleep(.2)
    query(port, "CREATE TABLE t (id INT PRIMARY KEY, n INT, f FLOAT, g INT, note TEXT)")
    for a in range(0, N, 1000): query(port, "INSERT INTO t (id, n, f, g, note) VALUES " + ", ".join(f"({i}, {i % 1000}, {i % 1000}.5, {i % 50}, 'note {i}')" for i in range(a, a + 1000)))
    try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/checkpoint", b"{}", {"content-type": "application/json"}), timeout=600).read()
    except Exception as e: print("checkpoint", e)
    S[name] = (port, p); print(name, "ready", flush=True)
time.sleep(3)
Q = {
    "SELECT SUM(n)": lambda i: f"SELECT SUM(n) AS s FROM t WHERE id >= {i % 7}",
    "SELECT SUM(n + 1)": lambda i: f"SELECT SUM(n + 1) AS s FROM t WHERE id >= {i % 7}",
    "SELECT g, SUM(n) GROUP BY g": lambda i: f"SELECT g, SUM(n) AS s FROM t WHERE id >= {i % 7} GROUP BY g ORDER BY g",
    "SELECT n * 2 + 1, 10,000 rows": lambda i: f"SELECT id, n * 2 + 1 AS s FROM t WHERE id BETWEEN {i * 10007 % (N - 10000)} AND {i * 10007 % (N - 10000) + 9999}",
    "SELECT CAST(f AS INT), 10,000 rows": lambda i: f"SELECT id, CAST(f AS INT) AS s FROM t WHERE id BETWEEN {i * 10007 % (N - 10000)} AND {i * 10007 % (N - 10000) + 9999}",
    "UPDATE n = n + 1, one row": lambda i: f"UPDATE t SET n = n + 1 WHERE id = {i * 7919 % N}",
    "UPDATE n = n + 1, 1,000 rows": lambda i: f"UPDATE t SET n = n + 1 WHERE id BETWEEN {i * 1009 % (N - 1000)} AND {i * 1009 % (N - 1000) + 999}",
}
bad = 0; print(f"\n| {N} rows, 1 client, median ms | " + " | ".join(S) + " | same answers |\n|---|" + "---|" * (len(S) + 1), flush=True)
for title, make in Q.items():
    times = {n: [] for n in S}; answers = {n: [] for n in S}; start = time.monotonic(); i = 0; most = 3000 if "one row" in title else 60
    while i < 6 or (i < most and time.monotonic() - start < 40):
        for name in (list(S) if i % 2 else list(S)[::-1]):
            t = time.monotonic(); raw = query(S[name][0], make(i)); d = (time.monotonic() - t) * 1000
            if i: times[name].append(d)
            answers[name].append(None if "UPDATE" in title else sorted(map(str, rows(raw))))
        i += 1
    same = all(a == answers[next(iter(S))] for a in answers.values()); bad += not same
    print(f"| {title} | " + " | ".join(f"{statistics.median(times[n]):.2f}" for n in S) + f" | {'yes' if same else 'NO'} |", flush=True)
print(f"\n| {N} rows, 8 clients, answers per second | " + " | ".join(S) + " |\n|---|" + "---|" * len(S))
for title in ("SELECT SUM(n)", "SELECT SUM(n + 1)", "SELECT n * 2 + 1, 10,000 rows", "UPDATE n = n + 1, one row", "UPDATE n = n + 1, 1,000 rows"):
    rates = {n: [] for n in S}
    for turn in range(3):
        for name in (list(S) if turn % 2 else list(S)[::-1]):
            done = [0] * 8; refused = []; stop = time.monotonic() + 8
            def work(k):
                i = k + turn * 100000
                while time.monotonic() < stop:
                    try: query(S[name][0], Q[title](i)); done[k] += 1
                    except RuntimeError as e: refused.append(str(e)[:150])
                    i += 8
            T = [threading.Thread(target=work, args=(k,)) for k in range(8)]; t = time.monotonic(); [x.start() for x in T]; [x.join() for x in T]
            rates[name].append(sum(done) / (time.monotonic() - t))
            if refused: print("refused", name, title, len(refused), refused[0])
    print(f"| {title} | " + " | ".join(f"{statistics.median(r):.1f}" for r in rates.values()) + " |", flush=True)
for name, (port, p) in S.items(): p.terminate(); p.wait(300)
sys.exit(bad and 1)
