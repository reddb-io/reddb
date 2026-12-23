# python3 join_index_bench.py NEW_FOLDER ROWS NAME=RED [NAME=RED ...]
# B-690: joins of one customer, on the tables of Docs' bench.mjs. All servers are open, the calls go by turns.
import json, hashlib, os, statistics, subprocess, sys, threading, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); N = int(sys.argv[2]); os.makedirs(OUT); S = {}
def query(port, sql):
    r = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(r, timeout=600) as x: return x.read()
def digest(raw):
    rows = [r["values"] for r in json.loads(raw)["result"]["records"]]
    return len(rows), hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:10]
STATUS = ["paid", "open", "sent", "done", "late", "held", "void"]
for k, (name, red) in enumerate(x.split("=", 1) for x in sys.argv[3:]):
    port = 47200 + 10 * k; env = {a: b for a, b in os.environ.items() if not a.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--path", f"{OUT}/{name}.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", "--http-handler-timeout-ms", "600000"], env=env, stdin=subprocess.DEVNULL, stdout=open(f"{OUT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        try: urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5); break
        except Exception:
            if p.poll() is not None: sys.exit(open(f"{OUT}/{name}.log").read()[-2000:])
            time.sleep(.2)
    for sql in ("CREATE TABLE orders (id INT PRIMARY KEY, email TEXT, status TEXT, created INT, customer INT, owner INT, note TEXT)", "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, region INT)", "CREATE TABLE regions (id INT PRIMARY KEY, title TEXT)",
                "CREATE INDEX i3 ON orders (customer)", "CREATE INDEX i4 ON orders (owner)"): query(port, sql)
    t = time.monotonic()
    for a in range(0, N, 1000):
        query(port, "INSERT INTO orders (id, email, status, created, customer, owner, note) VALUES " + ", ".join(f"({i}, 'user{i}@example.com', '{STATUS[i % 7]}', {i * 7919 % N}, {i % 5000}, {1 if i % 10 < 6 else i % 5000}, 'note {i} {'x' * 40}')" for i in range(a, a + 1000)))
    for a in range(0, 5000, 1000): query(port, "INSERT INTO customers (id, name, region) VALUES " + ", ".join(f"({i}, 'customer {i}', {i % 9})" for i in range(a, a + 1000)))
    query(port, "INSERT INTO regions (id, title) VALUES " + ", ".join(f"({i}, 'region {i}')" for i in range(9)))
    try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/checkpoint", b"{}", {"content-type": "application/json"}), timeout=600).read()
    except Exception as e: print("checkpoint", e)
    print(name, f"{N} rows written in {time.monotonic() - t:.0f} s", flush=True); S[name] = (port, p)
time.sleep(3)
J = "FROM orders o JOIN customers c ON o.customer = c.id"
Q = {
    "one customer": lambda i: f"SELECT o.id, c.name {J} WHERE c.id = {i * 37 % 5000}",
    "one customer, written as IN (SELECT ...)": lambda i: f"SELECT id FROM orders WHERE customer IN (SELECT id FROM customers WHERE id = {i * 37 % 5000})",
    "LEFT JOIN, one customer": lambda i: f"SELECT o.id, c.name FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.id = {i * 37 % 5000}",
    "one order": lambda i: f"SELECT o.id, c.name {J} WHERE o.id = {i * 997 % N}",
    "20 customers, ORDER BY, LIMIT 10": lambda i: f"SELECT o.id, c.name {J} WHERE c.id BETWEEN {i * 37 % 4000} AND {i * 37 % 4000 + 19} ORDER BY o.created DESC LIMIT 10",
    "customer with 60% of the rows, LIMIT 5": lambda i: f"SELECT o.id, c.name FROM orders o JOIN customers c ON o.owner = c.id WHERE c.id = 1 ORDER BY o.id LIMIT {5 + i}",
    "all rows, ORDER BY, LIMIT 10": lambda i: f"SELECT o.id, c.name {J} ORDER BY o.created DESC LIMIT {10 + i}",
    "three tables, one customer": lambda i: f"SELECT o.id, c.name, r.title {J} JOIN regions r ON r.id = c.region WHERE c.id = {i * 37 % 5000}",
}
bad = 0; print(f"\n| {N} rows, 1 client, median ms | " + " | ".join(S) + " | rows | same answers |\n|---|" + "---|" * (len(S) + 2), flush=True)
for title, make in ({} if os.environ.get("ONLY_CLIENTS") else Q).items():
    times = {n: [] for n in S}; answers = {n: [] for n in S}; start = time.monotonic(); i = 0
    while i < 4 or (i < 40 and time.monotonic() - start < 20):
        for name in (list(S) if i % 2 else list(S)[::-1]):
            t = time.monotonic(); raw = query(S[name][0], make(i)); d = (time.monotonic() - t) * 1000
            if i: times[name].append(d)
            answers[name].append(digest(raw))
        i += 1
    same = all(a == answers[next(iter(S))] for a in answers.values()); bad += not same
    print(f"| {title} | " + " | ".join(f"{statistics.median(times[n]):.2f}" for n in S) + f" | {answers[next(iter(S))][-1][0]} | {'yes' if same else 'NO'} |", flush=True)
print(f"\n| {N} rows, 8 clients, answers per second | " + " | ".join(S) + " |\n|---|" + "---|" * len(S))
for title in ("one customer", "one order", "one customer, written as IN (SELECT ...)"):
    rates = []
    for name, (port, p) in S.items():
        done = []; stop = time.monotonic() + (60 if os.environ.get("ONLY_CLIENTS") else 15)
        def work(k):
            i = k
            while time.monotonic() < stop: query(port, Q[title](i)); i += 8; done.append(1)
        T = [threading.Thread(target=work, args=(k,)) for k in range(8)]; t = time.monotonic(); [x.start() for x in T]; [x.join() for x in T]
        rates.append(len(done) / (time.monotonic() - t))
        print(name, title, f"{rates[-1]:.2f} answers per second", flush=True)
    print(f"| {title} | " + " | ".join(f"{r:.1f}" for r in rates) + " |", flush=True)
for name, (port, p) in S.items():
    m = open(f"/proc/{p.pid}/status").read().split("VmHWM:")[1].split()[0]; print(name, "peak memory", int(m) // 1024, "MB"); p.terminate(); p.wait(300)
sys.exit(bad and 1)
