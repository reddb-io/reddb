"""libc.py ROUNDS NAME=PROGRAM[+LIBRARY] ...

The same work for every program, in changing order: the first one is the base.
A program can run with a library that replaces the memory functions of its C
library. Loopback, made-up data. Any wrong answer stops."""
import json, os, shutil, socket, statistics, struct, subprocess, sys, threading, time, urllib.request

PORT = 16100
WORK = os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def http(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", data, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=900) as answer:
        return answer.read().decode()


def ask(sql):
    return [r["values"] for r in json.loads(http("/query", {"query": sql}))["result"]["records"]]


def start(program, where, cores, preload):
    os.makedirs(WORK, exist_ok=True)
    log = open(WORK + "/log", "ab")
    path = "--path=" if where == "memory" else f"--path={WORK}/a.rdb"
    process = subprocess.Popen(
        ["taskset", "-c", "0" if cores == 1 else f"0-{cores - 1}", program, "server", "--no-auth", path,
         "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
         "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=dict(ENV, **({"LD_PRELOAD": preload} if preload else {})), stdout=log, stderr=log, cwd=WORK)
    for _ in range(400):
        if process.poll() is not None:
            break
        try:
            http("/health")
            return process
        except OSError:
            time.sleep(.1)
    raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-1500:])


class Wire:
    def __init__(self):
        self.n = 0
        self.s = socket.create_connection(("127.0.0.1", PORT + 2), timeout=900)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1,
                                    "client_name": "load"}).encode())
        self.recv()
        self.send(0x13, b"{}")
        self.recv()

    def send(self, kind, body):
        self.n += 1
        self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)

    def some(self, n):
        data = b""
        while len(data) < n:
            more = self.s.recv(n - len(data))
            if not more:
                raise EOFError
            data += more
        return data

    def recv(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16))
        return kind, self.some(size - 16)

    def query(self, sql):
        text = sql.encode()
        self.send(0x28, struct.pack("<I", len(text)) + text + struct.pack("<I", 0))
        kind, body = self.recv()
        if kind != 2 or b'"ok":false' in body[:200]:
            raise RuntimeError((sql[:200], body[:300]))
        return body

def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def memory(process):
    return int(next(l for l in open(f"/proc/{process.pid}/status") if l.startswith("VmRSS")).split()[1]) // 1024


def timed(process, clients, times, work):
    waits, failed = [], []

    def run(client):
        connection, mine = Wire(), []
        try:
            for turn in range(times):
                began = time.perf_counter()
                work(client, turn, connection)
                mine.append(time.perf_counter() - began)
        except BaseException as error:
            failed.append(repr(error))
        waits.extend(mine)

    used, began = cpu(process), time.time()
    threads = [threading.Thread(target=run, args=(k,)) for k in range(clients)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    took, used = time.time() - began, cpu(process) - used
    if failed:
        raise SystemExit(f"FAILED {failed[:3]}")
    waits.sort()
    return dict(n=len(waits), per_s=round(len(waits) / took, 1), cpu_us=round(used / len(waits) * 1e6, 1),
                p50_ms=round(waits[len(waits) // 2] * 1e3, 3), p99_ms=round(waits[len(waits) * 99 // 100] * 1e3, 3))


DOCS, ROWS, KEYS = 24_500, 50_000, 2_000
REGIONS = ("us-east", "us-west", "eu-west", "eu-central", "sa-east", "ap-south", "ap-east", "ca-central")


def document(i):
    region = REGIONS[i % 8]
    return json.dumps({
        "doc_id": i, "region": region, "tier": "vip" if i % 20 == 0 else "std", "score": i % 1000,
        "amount": round(10 + i * 37 % 500 * .25, 2), "active": i % 10 != 0, "tags": ["cloud", "edge", f"g{i % 8}"],
        "profile": {"org": f"org_{i % 50}", "country": region[:2].upper(),
                    "prefs": {"theme": "dark", "alerts": i % 2 == 0}},
        "note": "N" * 180 + f"_{i}"}, separators=(",", ":"))


def rows(body):
    return [r.get("values", r) for r in json.loads(body)["result"]["records"]]


def expect(found, wanted, sql):
    if found != wanted:
        raise RuntimeError(f"WRONG {found} instead of {wanted}: {sql}")


def load():
    wire = Wire()
    wire.query("CREATE DOCUMENT docs")
    for first in range(1, DOCS + 1, 100):
        wire.query("INSERT INTO docs DOCUMENT VALUES " + ",".join(
            f"({document(i)})" for i in range(first, min(first + 100, DOCS + 1))))
    wire.query("CREATE INDEX docs_score ON docs (score) USING BTREE")
    wire.query("CREATE INDEX docs_id ON docs (doc_id) USING HASH")
    wire.query("CREATE TABLE people (id INT PRIMARY KEY, city TEXT, age INT, note TEXT)")
    wire.query("CREATE TABLE orders (id INT PRIMARY KEY, person INT, amount INT, state TEXT)")
    for first in range(1, ROWS + 1, 500):
        ids = range(first, first + 500)
        wire.query("INSERT INTO people (id, city, age, note) VALUES " + ",".join(
            f"({i}, 'city {i % 40}', {i % 90}, 'a short note about {i}')" for i in ids))
        wire.query("INSERT INTO orders (id, person, amount, state) VALUES " + ",".join(
            f"({i}, {i * 7919 % ROWS + 1}, {i % 700}, 'state {i % 5}')" for i in ids))
    wire.query("CREATE KV cache")
    for i in range(KEYS):
        wire.query(f"KV PUT cache.key{i} = 'value-{i}-{'x' * 60}'")
    wire.query("CREATE TABLE fresh (id INT PRIMARY KEY, city TEXT, age INT, note TEXT)")
    http("/checkpoint", {})


def lines(wire):
    def filter_(k):
        low = k * 13 % 990
        sql = f"SELECT doc_id, region, score, amount FROM docs WHERE score >= {low} AND score < {low + 10}"
        found = rows(wire.query(sql))
        expect((len(found), {r["score"] for r in found}), (len([i for s in range(low, low + 10) for i in
               range(s, DOCS + 1, 1000) if i]), set(range(low, low + 10))), sql)

    def by_field(k):
        i = k * 7919 % DOCS + 1
        sql = f"SELECT doc_id, region, score, amount FROM docs WHERE doc_id = {i}"
        expect([(r["doc_id"], r["score"]) for r in rows(wire.query(sql))], [(i, i % 1000)], sql)

    def by_key(k):
        i = k * 7919 % ROWS + 1
        sql = f"SELECT id, city, age, note FROM people WHERE id = {i}"
        expect([(r["id"], r["age"]) for r in rows(wire.query(sql))], [(i, i % 90)], sql)

    def key_value(k):
        i = k * 7919 % KEYS
        body = wire.query(f"KV GET cache.key{i}")
        expect(f"value-{i}-xxx".encode() in body, True, f"key{i}")

    def join(k):
        sql = (f"SELECT p.city, COUNT(*) AS n, SUM(o.amount) AS s FROM orders o JOIN people p ON p.id = o.person "
               f"WHERE o.amount >= {k % 5} GROUP BY p.city")
        expect(len(rows(wire.query(sql))), 40, sql)

    def group(k):
        sql = f"SELECT city, COUNT(*) AS n, SUM(age) AS s FROM people WHERE age >= {k % 5} GROUP BY city"
        expect(len(rows(wire.query(sql))), 40, sql)

    def scan(k):
        sql = f"SELECT COUNT(*) AS n FROM docs WHERE profile.org = 'org_{k % 50}'"
        expect(rows(wire.query(sql))[0]["n"], DOCS // 50, sql)

    def insert(k):
        first = next(numbers) * 100
        wire.query("INSERT INTO fresh (id, city, age, note) VALUES " + ",".join(
            f"({i}, 'city {i % 40}', {i % 90}, 'a short note about {i}')" for i in range(first, first + 100)))

    return [("documents: filter with an index", 400, filter_), ("documents: by an indexed field", 4000, by_field),
            ("documents: filter without an index", 25, scan), ("table: by key", 6000, by_key),
            ("key/value: read", 6000, key_value), ("table: JOIN with GROUP BY", 15, join),
            ("table: GROUP BY", 25, group), ("table: insert, 100 rows", 150, insert)]


numbers = iter(range(10**9))


def profile(process, name, work):
    """Where the time goes, by address. Needs `perf`."""
    recorder = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F", "997", "-p",
                                 str(process.pid), "-o", f"perf-{name}.data"], stderr=subprocess.DEVNULL)
    time.sleep(1)
    for k in range(1500):
        work(k)
    subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"])
    recorder.wait()
    maps = open(f"/proc/{process.pid}/maps").read()
    open(f"maps-{name}.txt", "w").write(maps)


def main(rounds, arms):
    results, names = {}, [name for name, _, _ in arms]
    for turn in range(rounds):
        order = arms[turn % len(arms):] + arms[:turn % len(arms)]
        for name, program, library in order if turn % 2 == 0 else order[::-1]:
            shutil.rmtree(WORK, True)
            process = start(program, "file", 2, library)
            load()
            process.terminate()
            process.wait()
            process = start(program, "file", 2, library)
            used = [m for m in open(f"/proc/{process.pid}/maps") if "/mem-" in m]
            expect(bool(used), bool(library), "the library is loaded")
            wire = Wire()
            wire.query("SET CONFIG runtime.result_cache.enabled = false")
            for what, times, work in lines(wire):
                for k in range(max(times // 5, 3)):
                    work(k)
                before, began = cpu(process), time.perf_counter()
                for k in range(times):
                    work(k)
                took, spent = time.perf_counter() - began, cpu(process) - before
                results.setdefault(what, {})[turn, name] = (took / times * 1e6, spent / times * 1e6)
                print("TIME", json.dumps(dict(turn=turn, program=name, what=what, us=round(took / times * 1e6, 1),
                                              cpu_us=round(spent / times * 1e6, 1))), flush=True)
            if turn == 0:
                profile(process, name, lines(wire)[0][2])
            process.kill()
            process.wait()
    print(f"\nSUMMARY: median of {rounds} rounds. Less time than {names[0]} is negative.")
    for what, found in results.items():
        for field, k in (("time", 0), ("CPU", 1)):
            for name in names:
                pairs = [100 * (found[t, name][k] / found[t, names[0]][k] - 1) for t in range(rounds)]
                print(f"{what:36}{field:5}{name:12}{statistics.median(found[t, name][k] for t in range(rounds)):10.1f} us"
                      f"{statistics.median(pairs):8.1f}%  less in {sum(p < 0 for p in pairs)} of {rounds}")
    print("END", flush=True)


main(int(sys.argv[1]), [(n, *(p.split("+", 1) + [""])[:2]) for n, p in (a.split("=", 1) for a in sys.argv[2:])])
