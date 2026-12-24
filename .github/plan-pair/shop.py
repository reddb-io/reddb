"""Times everyday reads of a shop against two or more builds, on one machine.

shop.py <folder with one program per arm> <results folder> <arm> <arm> ...

Every arm loads the same rows, makes a checkpoint and answers the same
statements. The value changes with every call and every answer is checked.
"""
import http.client, json, os, shutil, statistics, subprocess, sys, time
from pathlib import Path

ORDERS, CUSTOMERS, CALLS, WARM = 100_000, 5_000, 600, 20
PLACES, DOCS = 20_000, 20_000
LAT, LON = -23.42, -46.47


def customer_orders(c):
    # i * 31 % CUSTOMERS == c
    first = c * pow(31, -1, CUSTOMERS) % CUSTOMERS
    return [i for i in range(first, ORDERS + 1, CUSTOMERS) if i >= 1]


def prefix(p):
    return [r for s in range(6) for r in range(p * 10**s, min(ORDERS + 1, (p + 1) * 10**s))]


SHOP = {
    "join of one customer": (
        lambda k: f"SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = {k * 41 % CUSTOMERS}",
        lambda k: customer_orders(k * 41 % CUSTOMERS)),
    "orders of one customer": (
        lambda k: f"SELECT id, email FROM orders WHERE customer = {k * 37 % CUSTOMERS}",
        lambda k: customer_orders(k * 37 % CUSTOMERS)),
    "LIKE prefix": (
        lambda k: f"SELECT id, email FROM orders WHERE email LIKE 'user{1001 + k * 7}%'",
        lambda k: prefix(1001 + k * 7)),
    "primary key": (
        lambda k: f"SELECT id, email FROM orders WHERE id = {k * 97 % ORDERS + 1}",
        lambda k: [k * 97 % ORDERS + 1]),
    "count of a city": (
        lambda k: f"SELECT COUNT(*) AS n FROM orders WHERE city = {k % 100}",
        lambda k: ORDERS // 100),
}
MORE = {
    "join of one customer, more data": SHOP["join of one customer"],
    "geo count": (
        lambda k: f"SELECT COUNT(*) AS n FROM places WHERE GEO_DISTANCE(loc, {LAT + k * 0.0101:.4f}, {LON}) <= 5",
        None),
    "geo rows": (
        lambda k: f"SELECT doc_id FROM places WHERE GEO_DISTANCE(loc, {LAT + k * 0.0101:.4f}, {LON}) <= 1",
        None),
    "documents of a score range": (
        lambda k: f"SELECT doc_id, region, score FROM docs WHERE score >= {k * 31} AND score < {k * 31 + 10}",
        lambda k: list(range(k * 31, k * 31 + 10))),
    "count of a document score": (
        lambda k: f"SELECT COUNT(*) AS n FROM docs WHERE score >= {DOCS - 100 - k}",
        lambda k: 100 + k),
}


class Server:
    def __init__(self, program, folder, port):
        self.log = open(folder / "server.log", "w")
        env = dict(os.environ, REDDB_VAULT="false", REDDB_REQUIRE_AUTH="false", REDDB_AUTH="false",
                   REDDB_SLOW_QUERY_THRESHOLD_MS="1000", REDDB_SLOW_QUERY_SAMPLE_PCT="0")
        self.process = subprocess.Popen(
            ["taskset", "-c", "0,1", str(program), "server", "--role", "standalone", "--no-auth",
             "--path", str(folder / "data.rdb"), "--workers", "2", "--http-bind", f"127.0.0.1:{port}"],
            env=env, stdout=self.log, stderr=subprocess.STDOUT)
        self.port, self.connection = port, None
        for _ in range(300):
            try:
                self.call("GET", "/health")
                return
            except (OSError, http.client.HTTPException, RuntimeError):
                self.connection = None
                if self.process.poll() is not None:
                    break
                time.sleep(0.2)
        raise SystemExit("the server did not start:\n" + (folder / "server.log").read_text()[-3000:])

    def call(self, method, path, body=None):
        if self.connection is None:
            self.connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=300)
        self.connection.request(method, path, None if body is None else json.dumps(body), {"Content-Type": "application/json"})
        response = self.connection.getresponse()
        data = response.read()
        if response.status != 200:
            raise RuntimeError(f"{path} {response.status}: {data[:500]!r}")
        return data

    def query(self, sql):
        return self.call("POST", "/query", {"query": sql})

    def cpu_ms(self):
        fields = Path(f"/proc/{self.process.pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) * 1000 / os.sysconf("SC_CLK_TCK")

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(60)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self.log.close()


def rows(body):
    reply = json.loads(body)
    return [r.get("values", r) for r in reply.get("result", reply)["records"]]


def insert(server, into, values):
    for a in range(0, len(values), 500):
        server.query(f"INSERT INTO {into} VALUES " + ", ".join(values[a:a + 500]))


def load_shop(server):
    server.query("CREATE TABLE orders (id INT PRIMARY KEY, customer INT, created INT, status TEXT, city INT, email TEXT, note TEXT)")
    server.query("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)")
    for column in ("customer", "created", "status", "city", "email"):
        server.query(f"CREATE INDEX orders_{column} ON orders ({column})")
    insert(server, "customers (id, name)", [f"({i}, 'customer {i}')" for i in range(CUSTOMERS)])
    status = ("paid", "open", "sent", "done", "late", "held", "void")
    insert(server, "orders (id, customer, created, status, city, email, note)", [
        f"({i}, {i * 31 % CUSTOMERS}, {i * 7919 % ORDERS}, '{status[i * 13 % 7]}', {i * 17 % 100}, 'user{i}@example.com', 'note {i} {'x' * 40}')"
        for i in range(1, ORDERS + 1)])


def load_more(server):
    server.query("CREATE DOCUMENT places")
    server.query("CREATE DOCUMENT docs")
    insert(server, "places DOCUMENT", [
        "(" + json.dumps({"doc_id": i, "loc": {"lat": round(LAT + i % 1000 * 0.01, 4), "lon": round(LON + i // 1000 * 0.005, 4)}}) + ")"
        for i in range(PLACES)])
    insert(server, "docs DOCUMENT", [
        "(" + json.dumps({"doc_id": i, "region": f"r{i % 5}", "score": i, "amount": i * 3}) + ")" for i in range(DOCS)])
    server.query("CREATE INDEX places_loc ON places (loc) USING H3 (7)")
    server.query("CREATE INDEX docs_score ON docs (score) USING BTREE")


def measure(server, questions, answers):
    out = {}
    for name, (ask, want) in questions.items():
        times, before = [], None
        for k in range(-WARM, CALLS):
            if k == 0:
                before = server.cpu_ms()
            sql = ask(k % CALLS)
            start = time.perf_counter()
            body = server.query(sql)
            spent = (time.perf_counter() - start) * 1000
            if k >= 0:
                times.append((spent, body, k))
        cpu = (server.cpu_ms() - before) / CALLS
        for _, body, k in times:
            got = rows(body)
            counted = got and "n" in got[0]
            got = int(got[0]["n"]) if counted else sorted(int(r["id"] if "id" in r else r["o.id"] if "o.id" in r else r["doc_id"]) for r in got)
            expected = answers.setdefault((name, k), got) if want is None else want(k)
            if got != (expected if isinstance(expected, int) else sorted(expected)):
                raise SystemExit(f"WRONG ANSWER {name}, call {k}: {str(got)[:300]} instead of {str(expected)[:300]}")
        times = sorted(t for t, _, _ in times)
        out[name] = dict(median_ms=round(statistics.median(times), 3), p95_ms=round(times[int(CALLS * 0.95)], 3), cpu_ms=round(cpu, 3))
        print("   ", name, out[name], flush=True)
    return out


def main():
    programs, results, arms = Path(sys.argv[1]).resolve(), Path(sys.argv[2]), sys.argv[3:]
    os.sched_setaffinity(0, {2, 3})
    results.mkdir(parents=True, exist_ok=True)
    answers, all_runs = {}, []
    for turn, arm in enumerate(arms, 1):
        folder = results / f"{turn}-{arm}"
        folder.mkdir()
        print(turn, arm, flush=True)
        server = Server(programs / arm / "red", folder, 5600 + turn)
        try:
            server.query("SET CONFIG runtime.result_cache.enabled = false")
            load_shop(server)
            server.call("POST", "/checkpoint", {})
            time.sleep(3)
            got = measure(server, SHOP, answers)
            load_more(server)
            server.call("POST", "/checkpoint", {})
            time.sleep(3)
            got.update(measure(server, MORE, answers))
        finally:
            server.stop()
        for file in folder.iterdir():
            if file.name != "server.log":
                shutil.rmtree(file) if file.is_dir() else file.unlink()
        all_runs.append(dict(turn=turn, arm=arm, results=got))
        (results / "times.json").write_text(json.dumps(all_runs, indent=1))
    print("\n| Read | " + " | ".join(f"{r['turn']} {r['arm']}" for r in all_runs) + " |")
    print("|---" * (len(all_runs) + 1) + "|")
    for name in {**SHOP, **MORE}:
        print(f"| {name} | " + " | ".join("{median_ms} ({cpu_ms} CPU)".format(**r["results"][name]) for r in all_runs) + " |")


main()
