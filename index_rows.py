"""index_rows.py compare|profile <red> <name>

Loads 24,500 documents and 100,000 orders, stops and starts the server, and asks through an index.
`server_ms` ends when the last byte of the answer arrives, before the client reads the JSON.
`cpu_ms` is the CPU time of the server process for each question. Every answer is checked.
"""
import gzip, json, os, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, time

MODE, RED, NAME = sys.argv[1], os.path.abspath(sys.argv[2]), sys.argv[3]
TOTAL, WIRE, HTTP = 24500, 15050, 15000
REGIONS = ("us-east", "us-west", "eu-west", "eu-central", "sa-east", "ap-south", "ap-east", "ca-central")
os.sched_setaffinity(0, {2, 3})


def doc(i):
    region = REGIONS[i % 8]
    return {"doc_id": i, "region": region, "tier": "vip" if i % 20 == 0 else "std", "score": i % 1000,
            "amount": round(10 + i * 37 % 500 * 0.25, 2), "active": i % 10 != 0, "tags": ["cloud", "edge", f"g{i % 8}"],
            "profile": {"org": f"org_{i % 50}", "country": region.split("-")[0].upper(), "prefs": {"theme": "dark", "alerts": i % 2 == 0}},
            "note": "N" * 180 + f"_{i}"}


DOCS = [doc(i) for i in range(1, TOTAL + 1)]


class Wire:
    def __init__(self):
        self.n, self.s = 0, socket.create_connection(("127.0.0.1", WIRE), timeout=120)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "document-profile"}).encode())
        self.receive()
        self.send(0x13, b"{}")
        self.receive()

    def send(self, kind, body):
        self.n += 1
        self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)

    def some(self, n):
        out = bytearray(n)
        view = memoryview(out)
        while view:
            got = self.s.recv_into(view)
            if not got:
                raise EOFError
            view = view[got:]
        return out

    def receive(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16))
        return kind, self.some(size - 16)

    def ask(self, sql):
        text = sql.encode()
        start = time.perf_counter()
        self.send(0x28, struct.pack("<I", len(text)) + text + struct.pack("<I", 0))
        kind, body = self.receive()
        server = time.perf_counter() - start
        answer = json.loads(body)
        total = time.perf_counter() - start
        if kind != 2 or answer.get("ok") is False or answer.get("error"):
            raise RuntimeError(bytes(body[:400]))
        return [r.get("values", r) for r in answer.get("result", {}).get("records", [])], server * 1000, total * 1000


def start(folder):
    log = open("server.log", "ab")
    p = subprocess.Popen(["taskset", "-c", "0,1", RED, "server", "--http", "--http-bind", f"127.0.0.1:{HTTP}", "--wire-bind", f"127.0.0.1:{WIRE}",
                          "--path", folder + "/data.rdb", "--no-auth"], stdout=log, stderr=log)
    for _ in range(600):
        if p.poll() is not None:
            raise RuntimeError(open("server.log").read()[-3000:])
        try:
            w = Wire()
            w.ask("SELECT 1")
            return p, w
        except (OSError, EOFError, RuntimeError):
            time.sleep(0.1)
    raise RuntimeError("the server did not start")


def cpu(pid):
    total = 0
    for t in os.listdir(f"/proc/{pid}/task"):
        try:
            total += int(open(f"/proc/{pid}/task/{t}/schedstat").read().split()[0])
        except OSError:
            pass
    return total / 1e6


ORDERS = [dict(id=i, customer=i * 7919 % 10000, code=f"C{i % 5000:05d}-{i:06d}", amount=i % 977, note="n" * 60) for i in range(1, 100001)]
by_customer, by_code = {}, {}
for o in ORDERS:
    by_customer.setdefault(o["customer"], []).append(o)
    by_code.setdefault(o["code"][:6], []).append(o)
right = {}
for d in DOCS:
    right.setdefault(d["score"], []).append(d)
between = lambda v, n: [d for s in range(v, v + n) for d in right.get(s, [])]
D, O = ("doc_id", "region", "score", "amount"), ("id", "customer", "code", "amount")
QUERIES = {
    "documents, 10 scores (about 245)": (lambda v: f"SELECT doc_id, region, score, amount FROM bench_docs WHERE score >= {v % 900} AND score < {v % 900 + 10}", lambda v: between(v % 900, 10), D),
    "documents, 1 score (about 24)": (lambda v: f"SELECT doc_id, region, score, amount FROM bench_docs WHERE score = {v % 900}", lambda v: between(v % 900, 1), D),
    "orders of one customer (10)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE customer = {v}", lambda v: by_customer.get(v, []), O),
    "orders of 10 customers (100)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE customer >= {v} AND customer < {v + 10}", lambda v: [o for c in range(v, v + 10) for o in by_customer.get(c, [])], O),
    "orders of 100 customers (1000)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE customer >= {v} AND customer < {v + 100}", lambda v: [o for c in range(v, v + 100) for o in by_customer.get(c, [])], O),
    "code prefix (20)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE code LIKE 'C{v % 5000:05d}%'", lambda v: by_code[f"C{v % 5000:05d}"], O),
    "one order by its code (1)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE code = '{ORDERS[v]['code']}'", lambda v: [ORDERS[v]], O),
    "one order by its key (1)": (lambda v: f"SELECT id, customer, code, amount FROM orders WHERE id = {v + 1}", lambda v: [ORDERS[v]], O),
}


def measure(w, pid, what, values):
    sql, expected, show = QUERIES[what]
    server, answers, before = [], [], cpu(pid)
    for v in values:
        rows, s, _ = w.ask(sql(v))
        server.append(s)
        answers.append(rows)
    used = cpu(pid) - before
    for v, rows in zip(values, answers):
        if sorted(tuple(r[k] for k in show) for r in rows) != sorted(tuple(d[k] for k in show) for d in expected(v)):
            raise RuntimeError(f"WRONG ANSWER for {what} {v}: {str(rows)[:300]}")
    line = dict(name=NAME, what=what, questions=len(values), rows=len(answers[0]), server_ms=round(statistics.median(server), 4), cpu_ms=round(used / len(values), 4), longest_ms=round(max(server), 3))
    print(json.dumps(line), flush=True)
    open("results.jsonl", "a").write(json.dumps(line) + "\n")


mixed = lambda n: [(k * 7919 + 13) % 9900 for k in range(n)]
folder = tempfile.mkdtemp()
p, w = start(folder)
w.ask("CREATE DOCUMENT bench_docs")
for a in range(0, TOTAL, 100):
    w.ask("INSERT INTO bench_docs DOCUMENT VALUES " + ",".join("(" + json.dumps(d, separators=(",", ":")) + ")" for d in DOCS[a:a + 100]))
w.ask("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, code TEXT NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
for a in range(0, len(ORDERS), 1000):
    w.ask("INSERT INTO orders (id, customer, code, amount, note) VALUES " + ",".join("({id}, {customer}, '{code}', {amount}, '{note}')".format(**o) for o in ORDERS[a:a + 1000]))
w.ask("CREATE INDEX docs_score ON bench_docs (score) USING BTREE")
w.ask("CREATE INDEX orders_customer ON orders (customer) USING BTREE")
w.ask("CREATE INDEX orders_code ON orders (code) USING BTREE")
p.send_signal(signal.SIGTERM)
p.wait(120)
p, w = start(folder)
w.ask("SET CONFIG runtime.result_cache.enabled = false")
time.sleep(1)
for what in QUERIES:
    measure(w, p.pid, what, mixed(50))  # reads the pages into memory
for what in QUERIES:
    measure(w, p.pid, what, mixed(1500))
p.send_signal(signal.SIGTERM)
p.wait(120)
shutil.rmtree(folder)
