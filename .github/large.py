"""large.py lock|idle TURNS old=PROGRAM new=PROGRAM

lock: how long a large UPDATE outside a transaction takes, and how long a
      BEGIN on another connection waits meanwhile.
idle: SELECT COUNT(*), SUM(v) when nothing else runs.
The same work for both programs in alternating order. Loopback, made-up data.
holds: the same as beside, with the holders of the lock."""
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


def start(program, where, cores):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log = open(WORK + "/log", "ab")
    path = "--path=" if where == "memory" else f"--path={WORK}/a.rdb"
    process = subprocess.Popen(
        ["taskset", "-c", "0" if cores == 1 else f"0-{cores - 1}", program, "server", "--no-auth", path,
         "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
         "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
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
            raise RuntimeError(body[:300])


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


def fill(rows):
    connection = Wire()
    connection.query("SET CONFIG runtime.result_cache.enabled = false")
    connection.query("CREATE TABLE t (id INT PRIMARY KEY, v BIGINT, txt TEXT)")
    for first in range(1, rows + 1, 500):
        connection.query("INSERT INTO t (id, v, txt) VALUES " + ",".join(
            f"({i}, 0, 'some text of row {i}')" for i in range(first, min(first + 500, rows + 1))))
    http("/checkpoint", {})
    return connection


def check(rows, total):
    row = ask("SELECT COUNT(*) AS n, SUM(v) AS v FROM t")[0]
    if (row["n"], int(row["v"])) != (rows, total):
        raise SystemExit(f"WRONG {row} instead of {rows} {total}")


def lock(program, turn, name, show):
    for rows, times in ((172_800, 6), (1_000_000, 3)):
        process = start(program, "file", 4)
        connection, probe = fill(rows), Wire()
        for k in range(times):
            waits, stop = [], threading.Event()

            def ask_often():
                while not stop.is_set():
                    began = time.perf_counter()
                    probe.query("BEGIN")
                    waits.append(time.perf_counter() - began)
                    probe.query("ROLLBACK")
                    time.sleep(.002)

            other = threading.Thread(target=ask_often)
            other.start()
            time.sleep(.05)
            used, began = cpu(process), time.perf_counter()
            connection.query("UPDATE t SET v = v + 1")
            took, used = time.perf_counter() - began, cpu(process) - used
            stop.set()
            other.join()
            began = time.perf_counter()
            http("/checkpoint", {})
            show(f"{rows} rows", k, dict(statement_ms=took * 1e3, longest_begin_ms=max(waits) * 1e3,
                                         cpu_ms=used * 1e3, checkpoint_ms=(time.perf_counter() - began) * 1e3))
        check(rows, rows * times)
        process.kill()
        process.wait()


def holds(program, turn, name, show):
    beside(program, turn, name, show, quiet=False)
    beside(program, turn, name, show, only=("begin",))


def beside(program, turn, name, show, only=None, quiet=True):
    """How long other statements wait while a large UPDATE runs."""
    rows = 172_800
    process = start(program, "file", 4)
    connection = fill(rows)
    asked = {"sum": "SELECT COUNT(*) AS n, SUM(v) AS s FROM t", "count": "SELECT COUNT(*) AS n FROM t",
             "key": "SELECT v FROM t WHERE id = 77", "other table": "SELECT COUNT(*) AS n FROM u", "begin": "BEGIN"}
    asked = {what: sql for what, sql in asked.items() if not only or what in only}
    label = f"only {only[0]}" if only else "beside"
    connection.query("CREATE TABLE u (id INT PRIMARY KEY)")
    connection.query("INSERT INTO u (id) VALUES (1), (2)")
    for k in range(3):
        http("/checkpoint", {})
        waits, stop = {what: [] for what in asked}, threading.Event()

        def ask_often(what):
            wire = Wire()
            while not stop.is_set():
                began = time.perf_counter()
                wire.query(asked[what])
                waits[what].append(time.perf_counter() - began)
                if what == "begin":
                    wire.query("ROLLBACK")
                time.sleep(.02)

        others = [threading.Thread(target=ask_often, args=(what,)) for what in asked]
        [t.start() for t in others]
        time.sleep(.2)
        began, first, used = time.perf_counter(), time.time(), cpu(process)
        connection.query("UPDATE t SET v = v + 1")
        took, used = time.perf_counter() - began, cpu(process) - used
        stop.set()
        [t.join() for t in others]
        show(f"{label}: UPDATE", k, dict(statement_ms=took * 1e3, cpu_ms=used * 1e3))
        if not quiet or only:
            time.sleep(.5)
            for line in open(WORK + "/log", errors="replace"):
                if line.startswith(("HOLD", "WAIT")):
                    end = (int(line.split("ends ")[1].split(":")[0]) / 1e3 - first)
                    if end > 0:
                        print(f"LOCK {name} {turn} {label} {k} at {end:.1f} of {took:.1f} s:", line.strip()[:900])
        for what, found in waits.items():
            show(f"{label}: {what}", k, dict(longest_ms=max(found) * 1e3, answers=len(found)))
    check(rows, rows * 3)
    process.kill()
    process.wait()


def profile(program, turn, name, show):
    """Where the time of the large UPDATE goes, and what it leaves on the disk."""
    for rows in (10_000, 172_800, 1_000_000):
        process = start(program, "file", 4)
        connection = fill(rows)
        for k in range(3):
            data = f"perf-{name}-{k}.data"
            recorder = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F",
                                         "199" if rows > 10_000 else "2999", "-g", "-p",
                                         str(process.pid), "-o", data], stderr=subprocess.DEVNULL)
            time.sleep(1)
            peak, stop = [0, 0], threading.Event()

            def watch():
                while not stop.wait(.5):
                    peak[0] = max(peak[0], memory(process))
                    peak[1] = max(peak[1], sum(e.stat().st_size for e in os.scandir(WORK) if e.is_file()) >> 20)

            other = threading.Thread(target=watch)
            other.start()
            used, began = cpu(process), time.perf_counter()
            connection.query("UPDATE t SET v = v + 1")
            took, used = time.perf_counter() - began, cpu(process) - used
            stop.set()
            other.join()
            subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"])
            recorder.wait()
            show(f"{rows} rows, statement {k}", 0, dict(statement_ms=took * 1e3, row_us=took * 1e6 / rows,
                                                        cpu_ms=used * 1e3, peak_mb=peak[0], files_mb=peak[1]))
            for kind, more in (("self", ["--no-children"]), ("total", ["--children"])):
                text = subprocess.run(["sudo", "perf", "report", "-i", data, "--stdio", "-g", "none", "--sort",
                                       "comm,symbol", "--percent-limit", "0.3", *more],
                                      capture_output=True, text=True).stdout
                open(f"report-{rows}-{turn}-{name}-{k}-{kind}.txt", "w").write(text)
            subprocess.run(["sudo", "rm", "-f", data])
            http("/checkpoint", {})
        check(rows, rows * 3)
        process.kill()
        process.wait()


def idle(program, turn, name, show):
    rows = 250_000
    process = start(program, "file", 4)
    connection = fill(rows)
    sql = "SELECT COUNT(*) AS n, SUM(v) AS s FROM t"

    def read(client, turn, wire):
        wire.query(sql)

    def compute(client, turn, wire):
        wire.query("SELECT COUNT(*) AS n, SUM(v + 0) AS s FROM t")

    def measure(what, clients, times, work):
        timed(process, clients, max(times // 10, 2), work)
        got = timed(process, clients, times, work)
        show(what, 0, dict(mean_ms=1e3 * clients / got["per_s"], p50_ms=got["p50_ms"], p99_ms=got["p99_ms"], cpu_us=got["cpu_us"]))

    measure("saved columns, 1 client", 1, 3000, read)
    measure("saved columns, 4 clients", 4, 3000, read)
    measure("from the rows, 1 client (for scale)", 1, 40, compute)
    connection.query("UPDATE t SET v = v + 1 WHERE id = 7")
    measure("after one UPDATE, 1 client", 1, 200, read)
    measure("after one UPDATE, 4 clients", 4, 100, read)
    check(rows, 1)
    process.kill()
    process.wait()


def main(kind, turns, programs):
    results = {}
    for turn in range(turns):
        for name, program in programs if turn % 2 == 0 else programs[::-1]:
            def show(what, k, result):
                results.setdefault(what, {})[turn, k, name] = result
                print("TIME", json.dumps(dict(program=name, turn=turn, k=k, what=what,
                                              **{f: round(v, 3) for f, v in result.items()})), flush=True)
            kind(program, turn, name, show)
    print("\nSUMMARY: medians, new against old, then every pair. More is slower.")
    for what, found in results.items():
        keys = sorted({(t, k) for t, k, _ in found})
        for field in next(iter(found.values())):
            old = [found[t, k, "old"][field] for t, k in keys]
            for name, _ in programs:
                if name == "old":
                    continue
                new = [found[t, k, name][field] for t, k in keys]
                pairs = [100 * (b / a - 1) if a else 0 for a, b in zip(old, new)]
                print(f"{what:38}{field:18}{name:6}{statistics.median(old):12.3f}{statistics.median(new):12.3f}"
                      f"{statistics.median(pairs):8.2f}%  " + " ".join(f"{p:5.1f}" for p in pairs))
    print("END", flush=True)


main({"lock": lock, "idle": idle, "profile": profile, "beside": beside, "holds": holds}[sys.argv[1]], int(sys.argv[2]), [a.split("=", 1) for a in sys.argv[3:]])
