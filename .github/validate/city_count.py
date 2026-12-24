"""One-client RedWire read workload, with a fresh indexed data set per pass."""
import collections
import http.client
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

versions = sys.argv[1:]
sys.argv = ["vload.py", "0", "15950", "15900", "x"]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import vload

status = ("paid", "open", "sent", "done", "late", "held", "void")
n = 100000
customers = 5000
by_customer = collections.defaultdict(list)
by_status = collections.Counter()
by_time = {}
orders = []
for i in range(1, n + 1):
    c = i * 31 % customers
    t = i * 7919 % n
    s = status[i * 13 % 7]
    by_customer[c].append(i)
    by_status[s] += 1
    by_time[t] = i
    orders.append(f"({i}, {c}, {t}, '{s}', {i*17%100}, 'user{i}@example.com', 'note {i} {'x'*40}')")


def fixture(sql):
    if not any(x.get("key") == "runtime.result_cache.enabled" and str(x.get("value")).lower() == "false"
               for x in sql("SHOW CONFIG runtime.result_cache.enabled")):
        sql("SET CONFIG runtime.result_cache.enabled = false")
    config = sql("SHOW CONFIG runtime.result_cache.enabled")
    assert len(config) == 1 and str(config[0]["value"]).lower() == "false", config
    sql("CREATE TABLE orders (id INT PRIMARY KEY, customer INT, created INT, status TEXT, city INT, email TEXT, note TEXT)")
    sql("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)")
    for field in ["customer", "created", "status", "city", "email"]:
        sql(f"CREATE INDEX orders_{field} ON orders ({field})")
    for j in range(0, customers, 500):
        sql("INSERT INTO customers (id, name) VALUES " +
            ",".join(f"({i}, 'customer {i}')" for i in range(j, j + 500)))
    for j in range(0, n, 500):
        sql("INSERT INTO orders (id, customer, created, status, city, email, note) VALUES " +
            ",".join(orders[j:j+500]))
    client = http.client.HTTPConnection("127.0.0.1", 15900, timeout=120)
    client.request("POST", "/checkpoint", "{}", {"Content-Type": "application/json"})
    reply = client.getresponse()
    assert reply.status == 200, reply.read()[:300]
    reply.read()
    client.close()
    time.sleep(3)


def workload(k):
    customer = k * 37 % customers
    yield "customer", f"SELECT id, email FROM orders WHERE customer = {customer}", [(i, f"user{i}@example.com") for i in by_customer[customer]]
    customer = k * 41 % customers
    yield "join", f"SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = {customer}", [(i, f"customer {customer}") for i in by_customer[customer]]
    yield "latest", "SELECT id, created FROM orders ORDER BY created DESC LIMIT 10", [(by_time[t], t) for t in range(n-1, n-11, -1)]
    cursor = (k * 7001 + 500) % n
    yield "cursor", f"SELECT id, created FROM orders WHERE created < {cursor} ORDER BY created DESC LIMIT 10", [(by_time[t], t) for t in range(cursor-1, cursor-11, -1)]
    yield "status", f"SELECT COUNT(*) AS n FROM orders WHERE status = '{status[k%7]}'", [(by_status[status[k%7]],)]
    yield "range", f"SELECT COUNT(*) AS n FROM orders WHERE created >= {k*331} AND created < {k*331+14000}", [(14000,)]
    yield "city", f"SELECT COUNT(*) AS n FROM orders WHERE city = {k%100}", [(1000,)]
    p = 1001 + k * 37
    yield "prefix", f"SELECT id, email FROM orders WHERE email LIKE 'user{p}%'", [(i, f"user{i}@example.com") for i in [p, *range(p * 10, p * 10 + 10)]]


def check(op, rows, expected):
    result = []
    for row in rows:
        fields = {k.split(".")[-1]: int(v) if isinstance(v, str) and v.isdigit() else v for k, v in row.items()}
        assert len(row) == len(expected[0])
        result.append(tuple(fields[k] for k in ("n", "id", "created", "email", "name") if k in fields))
    if op not in ("latest", "cursor"):
        result.sort()
    assert result == expected, (op, result[:2], expected[:2])


def measure(name, sql, cpu, iteration):
    jobs = list(zip(*(workload(k) for k in range(203))))
    for queries in jobs:
        for op, q, want in queries[200:]:
            check(op, sql(q), want)
        times = []
        before = cpu()
        start = time.monotonic()
        for op, q, want in queries[:200]:
            t = time.monotonic()
            rows = sql(q)
            times.append((time.monotonic() - t) * 1000)
            check(op, rows, want)
            if len(times) >= 10 and time.monotonic() - start > 10:
                break
        print("READ", name, iteration, op, "calls", len(times), "median_ms",
              round(statistics.median(times), 3), "cpu_ms", round((cpu()-before)/len(times), 3), flush=True)
    for op, q, _ in workload(1):
        if op in ("city", "status", "range"):
            print("PLAN", name, op, str(sql("EXPLAIN " + q))[:800], flush=True)


def profile(name, sql, pid):
    # Sample only after the timed pass. The compiler settings stay the same.
    for item in ("city", "status", "range"):
        if item != "city" and name != "head":
            continue
        requests = [next(r for r in workload(k) if r[0] == item) for k in range(200)]
        path = Path("profiles") / (name + "-" + item)
        out = str(path) + ".data"
        proc = subprocess.Popen(["sudo", "perf", "record", "-o", out, "-e", "cpu-clock:u",
                                 "-F", "499", "--call-graph", "dwarf,8192", "-p", pid, "--", "sleep", "9"])
        k = 0
        while proc.poll() is None:
            op, q, want = requests[k % len(requests)]
            check(op, sql(q), want)
            k += 1
        print("PROFILE", name, item, k, proc.returncode, flush=True)
        if proc.returncode == 0 and k:
            with path.with_suffix(".txt").open("w") as report:
                subprocess.run(["sudo", "perf", "report", "--stdio", "--no-children", "-g", "none",
                                "--percent-limit", "0.15", "--sort", "symbol", "-i", out], stdout=report, check=True)
            print(path.with_suffix(".txt").read_text()[:2000], flush=True)
            subprocess.run(["sudo", "chown", str(os.getuid()), out], check=True)


def run(name, iteration):
    image = "python:3.12-slim-trixie"
    args = ["docker", "run", "-d", "--cpus=2", "--memory=2304m", "--memory-swap=2304m",
            "-p", "127.0.0.1:15950:5050", "-p", "127.0.0.1:15900:5000",
            "-v", str(Path(name, "red").resolve()) + ":/red:ro", "-v", "/data",
            "-e", "REDDB_VAULT=false", "-e", "REDDB_REQUIRE_AUTH=false", "-e", "REDDB_AUTH=false",
            "-e", "REDDB_RUNTIME_RESULT_CACHE_ENABLED=false", "-e", "REDDB_SLOW_QUERY_THRESHOLD_MS=1000",
            "-e", "REDDB_SLOW_QUERY_SAMPLE_PCT=0", image, "/red", "server", "--role", "standalone",
            "--no-auth", "--path", "/data/data.rdb", "--workers", "2", "--http-max-handlers", "32",
            "--http-execution-workers", "16", "--http-bind", "0.0.0.0:5000", "--wire-bind", "0.0.0.0:5050"]
    cid = subprocess.check_output(args, text=True).strip()
    try:
        for _ in range(120):
            try:
                wire = vload.Wire()
                break
            except (OSError, EOFError):
                time.sleep(.2)
        else:
            raise RuntimeError("server did not start")
        def sql(query):
            reply = json.loads(wire.ask(query))
            if reply.get("error") or reply.get("ok") is False:
                raise RuntimeError(str(reply)[:200])
            return [r.get("values", r) for r in reply.get("result", {}).get("records", [])]
        pid = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", cid], text=True).strip()
        cgroup = Path("/sys/fs/cgroup") / Path(f"/proc/{pid}/cgroup").read_text().split("::")[-1].strip().lstrip("/")
        def cpu():
            return int(dict(x.split() for x in (cgroup / "cpu.stat").read_text().splitlines())["usage_usec"]) / 1000
        fixture(sql)
        measure(name, sql, cpu, iteration)
        assert {"orders_" + field for field in ("city", "customer", "created", "status", "email")} <= {x["name"] for x in sql("SHOW INDEXES ON orders")}
        if iteration == 3 and os.environ.get("COUNT_PROFILE"):
            profile(name, sql, pid)
        wire.s.close()
    except Exception:
        subprocess.run(["docker", "logs", "--tail", "8", cid])
        raise
    finally:
        subprocess.run(["docker", "rm", "-fv", cid], check=True)


if __name__ == "__main__":
    for i in range(3):
        for name in versions[-i:] + versions[:-i]:
            run(name, i+1)
