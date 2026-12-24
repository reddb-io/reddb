"""document_profile.py compare|profile <red> <name>

Loads 24,500 documents, stops and starts the server, and asks for the documents in a range.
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


SHOW = ("doc_id", "region", "score", "amount")
rows_sql = lambda v: f"SELECT doc_id, region, score, amount FROM bench_docs WHERE score >= {v} AND score < {v + 10}"
count_sql = lambda v: f"SELECT COUNT(*) AS n FROM bench_docs WHERE score >= {v} AND score < {v + 10}"
right = {v: sorted(tuple(d[k] for k in SHOW) for d in DOCS if v <= d["score"] < v + 10) for v in range(1000)}


def check(v, rows, count):
    got = rows[0]["n"] == len(right[v]) if count else sorted(tuple(r[k] for k in SHOW) for r in rows) == right[v]
    if not got:
        raise RuntimeError(f"WRONG ANSWER for {v}: {str(rows)[:300]}")


def measure(w, pid, what, values, count=False):
    sql = count_sql if count else rows_sql
    server, total, answers, before = [], [], [], cpu(pid)
    for v in values:
        rows, s, t = w.ask(sql(v))
        server.append(s)
        total.append(t)
        answers.append(rows)
    used = cpu(pid) - before
    for v, rows in zip(values, answers):
        check(v, rows, count)
    line = dict(name=NAME, mode=MODE, what=what, questions=len(values), server_ms=round(statistics.median(server), 3),
                client_ms=round(statistics.median(total), 3), cpu_ms=round(used / len(values), 3), first_ms=round(server[0], 3), longest_ms=round(max(server), 3))
    print(json.dumps(line), flush=True)
    open("results.jsonl", "a").write(json.dumps(line) + "\n")


mixed = lambda n, top: [(k * 7919 + 13) % top for k in range(n)]
folder = tempfile.mkdtemp()
p, w = start(folder)
w.ask("CREATE DOCUMENT bench_docs")
for a in range(0, TOTAL, 100):
    w.ask("INSERT INTO bench_docs DOCUMENT VALUES " + ",".join("(" + json.dumps(d, separators=(",", ":")) + ")" for d in DOCS[a:a + 100]))
p.send_signal(signal.SIGTERM)
p.wait(60)
p, w = start(folder)
w.ask("SET CONFIG runtime.result_cache.enabled = false")
measure(w, p.pid, "rows, new values", mixed(100, 900))
measure(w, p.pid, "rows, same value", [13] * 100)
measure(w, p.pid, "count, new values", mixed(100, 900), True)
measure(w, p.pid, "count, same value", [13] * 100, True)
w.ask("CREATE INDEX idx_bdocs_score ON bench_docs (score) USING BTREE")
time.sleep(1)
measure(w, p.pid, "indexed, new values", mixed(200, 940))
measure(w, p.pid, "indexed, same value", [13] * 200)
if MODE == "profile":
    values = mixed(20000, 940)
    recorder = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock", "-F", "1999", "-g", "-p", str(p.pid), "-o", "perf.data", "--", "sleep", "20"])
    time.sleep(0.5)
    n, server, total, before, begin = 0, [], [], cpu(p.pid), time.time()
    while recorder.poll() is None:
        v = values[n % len(values)]
        rows, s, t = w.ask(rows_sql(v))
        if n % 50 == 0:
            check(v, rows, False)
        server.append(s)
        total.append(t)
        n += 1
    line = dict(name=NAME, mode=MODE, what="indexed, under perf", questions=n, seconds=round(time.time() - begin, 2), server_ms=round(statistics.median(server), 3),
                client_ms=round(statistics.median(total), 3), cpu_ms=round((cpu(p.pid) - before) / n, 3))
    print(json.dumps(line), flush=True)
    open("results.jsonl", "a").write(json.dumps(line) + "\n")
    if recorder.returncode:
        raise RuntimeError("perf record failed")
    for path, more in (("inclusive.txt", ["--children"]), ("self.txt", ["--no-children"]), ("threads.txt", ["--no-children", "--sort", "comm"])):
        sort = [] if "--sort" in more else ["--sort", "symbol"]
        subprocess.run(["perf", "report", "-i", "perf.data", "--stdio", "--no-inline", "-g", "none", "--percent-limit", "0.3", *more, *sort], stdout=open(path, "w"), check=True)
    with gzip.open("stacks.gz", "wb") as out:
        script = subprocess.Popen(["perf", "script", "-i", "perf.data", "--no-inline", "-F", "comm,tid,ip,sym"], stdout=subprocess.PIPE)
        shutil.copyfileobj(script.stdout, out)
        if script.wait():
            raise RuntimeError("perf script failed")
    print(open("threads.txt").read()[-1500:], open("inclusive.txt").read()[:9000], flush=True)
p.send_signal(signal.SIGTERM)
p.wait(60)
shutil.rmtree(folder)
