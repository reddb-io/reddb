"""lockload.py plain=PROGRAM counting=PROGRAM   One-row UPDATEs by key, prepared, no login: who waits for which lock.

Cases: 1 and 16 tables, each with 1 and 3 CPUs for the server, 16 clients. Each case with a fresh server, 200,000 rows
in all, saved first; then no save until the end of the case. Order: plain, counting, counting, plain.
Settings by environment: CORES="1,3" TABLES="1,16" SECONDS=8 REST=0 (pause before each case) ROUNDS=1 CLIENT_CPUS, WORK (folder).
Server on CPUs 0 to cores-1. Loopback, made-up data."""
import json, multiprocessing as mp, os, random, shutil, socket, struct, subprocess, sys, tempfile, time, urllib.request

programs = [a.split("=", 1) for a in sys.argv[1:]]
E = os.environ.get
CORES, TABLES = [[int(x) for x in E(k, d).split(",")] for k, d in (("CORES", "1,3"), ("TABLES", "1,16"))]
SECONDS, REST, ROUNDS = float(E("SECONDS", "8")), float(E("REST", "0")), int(E("ROUNDS", "1"))
WORK, CLIENTS, ROWS, WIRE, HTTP = E("WORK", "/tmp"), 16, 200000, 45898, 45896
CPUS = os.cpu_count()


class Wire:
    def __init__(self):
        self.n = 0
        self.s = socket.create_connection(("127.0.0.1", WIRE), timeout=120)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode())
        self.recv()
        self.send(0x13, b"{}")
        self.recv()

    def send(self, kind, body):
        self.n += 1
        self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)

    def some(self, n):
        b = b""
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x:
                raise EOFError
            b += x
        return b

    def recv(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16))
        return kind, self.some(size - 16)

    def query(self, sql):
        b = sql.encode()
        self.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0))
        kind, body = self.recv()
        if kind != 2 or b'"ok":false' in body[:200]:
            raise RuntimeError(f"{sql[:80]}: {kind} {body[:300]}")
        return body

    def prepare(self, number, sql):
        b = sql.encode()
        self.send(0x0D, struct.pack("<II", number, len(b)) + b)
        kind, body = self.recv()
        if kind != 0x0E:
            raise RuntimeError(f"prepare: {kind} {body[:300]}")
        assert struct.unpack("<IH", body[:6]) == (number, 1), body

    def execute(self, number, value):
        self.send(0x0F, struct.pack("<IHBq", number, 1, 1, value))
        kind, body = self.recv()
        if kind == 3 or b"error" in body[:100]:
            raise RuntimeError(f"execute: {kind} {body[:300]}")


def stripe(name):
    h = 0xCBF29CE484222325
    for byte in name.encode():
        h = (h ^ byte) * 0x100000001B3 % 2**64
    return (h ^ h >> 32 ^ h >> 16) % 128


def names(count):
    """Tables that don't share a lock of the 128 that go by the name."""
    out, seen, n = [], set(), 0
    while len(out) < count:
        name = f"t{n}"
        n += 1
        if stripe(name) not in seen:
            seen.add(stripe(name))
            out.append(name)
    return out


def client_cpus(cores):
    given = E("CLIENT_CPUS")
    return {int(c) for c in given.split(",")} if given else set(range(cores, CPUS)) or {CPUS - 1}


def client(k, tables, rows, cpus, ready, go, end, q):
    os.sched_setaffinity(0, cpus)
    w, r = Wire(), random.Random(k)
    for i, table in enumerate(tables):
        w.prepare(i + 1, f"UPDATE {table} SET n = n + 1 WHERE id = $1")
    ready.release()
    go.wait()
    out = []
    while True:
        t = time.time()
        if t >= end.value:
            break
        w.execute(r.randrange(len(tables)) + 1, r.randrange(rows))
        out.append((time.time(), time.time() - t))
    q.put(out)


def cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def saves():
    text = urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=30).read().decode()
    return {l.split()[0]: float(l.split()[-1]) for l in text.splitlines() if "checkpoint" in l and "total" in l and l[0] != "#"}


def case(label, program, cores, count):
    time.sleep(REST)
    folder = tempfile.mkdtemp(prefix="locks-", dir=WORK)
    hold, counts = folder + "/hold", folder + "/counts"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    env.update(REDDB_MEMORY_BUDGET=str(4 << 30), RED_MEASURE_HOLD_SAVES=hold, RED_LOCK_COUNTS=counts, RUST_LOG="info")
    log = open(folder + "/log", "ab")
    server = subprocess.Popen(
        ["taskset", "-c", f"0-{cores - 1}", program, "server", "--path", folder + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}",
         "--grpc-bind", f"127.0.0.1:{HTTP + 1}", "--wire-bind", f"127.0.0.1:{WIRE}"],
        env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    try:
        for _ in range(600):
            try:
                w = Wire()
                break
            except (OSError, EOFError):
                assert server.poll() is None, open(folder + "/log").read()[-800:]
                time.sleep(0.1)
        tables, rows = names(count), ROWS // count
        for table in tables:
            w.query(f"CREATE TABLE {table} (id INT PRIMARY KEY, n INT, note TEXT)")
            for s in range(0, rows, 500):
                values = ",".join(f"({i}, 0, '{'made up text ' * 6}')" for i in range(s, min(s + 500, rows)))
                w.query(f"INSERT INTO {table} (id, n, note) VALUES {values}")
        urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"", method="POST"), timeout=300).read()
        open(hold, "w").close()
        time.sleep(1)
        ready, go, end, q = mp.Semaphore(0), mp.Event(), mp.Value("d", 0), mp.Queue()
        clients = [mp.Process(target=client, args=(k, tables, rows, client_cpus(cores), ready, go, end, q)) for k in range(CLIENTS)]
        for p in clients:
            p.start()
        for _ in clients:
            ready.acquire()
        before, start = saves(), time.time()
        end.value = start + SECONDS + 1.5
        go.set()
        time.sleep(1)
        from_time, from_cpu = time.time(), cpu(server.pid)
        time.sleep(SECONDS)
        to_time, to_cpu = time.time(), cpu(server.pid)
        done = [x for _ in clients for x in q.get()]
        for p in clients:
            p.join()
        after = saves()
        total = sum(json.loads(w.query(f"SELECT SUM(n) AS s FROM {t}"))["result"]["records"][0]["values"]["s"] for t in tables) if E("CHECK_SUMS") else None
        inside = [wait for at, wait in done if from_time <= at < to_time]
        number, seconds = len(inside), to_time - from_time
        print(f"\nCASE {label} cores={cores} tables={count}: {number / seconds:.0f} statements/s, CPU {1e6 * (to_cpu - from_cpu) / number:.1f} us "
              f"per statement, {(to_cpu - from_cpu) / seconds:.2f} CPUs, wait of a client: mean {1e6 * sum(inside) / number:.0f} us, "
              f"p99 {1e6 * sorted(inside)[number * 99 // 100]:.0f} us, most {1e3 * max(inside):.1f} ms; saves in between: "
              f"{ {k: after[k] - v for k, v in before.items() if after.get(k, v) != v} or 'none'}; changed {len(done)}, sum {total}", flush=True)
        if os.path.exists(counts):
            print_table(counts, from_time, to_time, done)
        return number / seconds
    finally:
        server.kill()
        server.wait()
        if sys.exc_info()[0]:
            print(open(folder + "/log", errors="replace").read()[-1500:])
        shutil.rmtree(folder, ignore_errors=True)


def print_table(path, from_time, to_time, done):
    lines = {}
    for line in open(path):
        at, thread, lock, *numbers = line.split()
        lines.setdefault(int(at) / 1000, {})[thread, lock] = [int(n) for n in numbers]
    times = [t for t in sorted(lines) if from_time - 0.5 <= t <= to_time + 0.5]
    first, last = times[0], times[-1]
    waits = [wait for at, wait in done if first <= at < last]
    number, clients_ns = len(waits), 1e9 * sum(waits)
    print(f"{last - first:.1f} s, {number} statements. Share: of the time in which the 16 clients waited for an answer.")
    print(f"{'thread':<22}{'lock':<17}{'takes/stmt':>11}{'busy %':>8}{'wait share %':>13}{'wait us/stmt':>13}{'longest ms':>11}{'held us':>9}{'held us/stmt':>13}{'signal share %':>15}")
    out = []
    for key, now in lines[last].items():
        old = lines[first].get(key, [0] * 8)
        takes, busy, wait, _, samples, held, signals, signal = [a - b for a, b in zip(now, old)]
        longest = max(lines[t].get(key, [0] * 8)[3] for t in times[1:])
        each = held / samples / 1e3 if samples else 0
        out.append((wait + signal, key, takes, busy, wait, longest, each, signal))
    for _, (thread, lock), takes, busy, wait, longest, each, signal in sorted(out, reverse=True):
        if takes >= number / 50 or wait + signal >= clients_ns / 1000:
            print(f"{thread:<22}{lock:<17}{takes / number:>11.2f}{100 * busy / max(takes, 1):>8.1f}{100 * wait / clients_ns:>13.2f}{wait / number / 1e3:>13.2f}"
                  f"{longest / 1e6:>11.2f}{each:>9.2f}{each * takes / number:>13.2f}{100 * signal / clients_ns:>15.2f}")


if __name__ == "__main__":
    print(f"{CPUS} CPUs, {SECONDS} s, stripes of the tables: {[stripe(n) for n in names(max(TABLES))]}")
    speeds = {}
    for round_ in range(ROUNDS):
        for cores in CORES:
            for count in TABLES:
                for label, program in programs + programs[::-1]:
                    speeds.setdefault((cores, count, label), []).append(case(label, program, cores, count))
    print("\nStatements per second. More than 3% between the two: the counters disturb too much.")
    for cores in CORES:
        for count in TABLES:
            each = {label: speeds[cores, count, label] for label, _ in programs}
            mean = {label: sum(v) / len(v) for label, v in each.items()}
            print(f"cores={cores} tables={count}: " + ", ".join(f"{k} {' '.join(f'{x:.0f}' for x in v)}" for k, v in each.items())
                  + (f", counting against plain {100 * (mean['counting'] / mean['plain'] - 1):+.1f}%" if {"plain", "counting"} <= set(mean) else ""))
