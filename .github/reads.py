"""reads.py TURNS old=PROGRAM new=PROGRAM old-b=PROGRAM new-b=PROGRAM

"-b" is the same source with another alignment of the machine code. The
difference between a program and its "-b" is what a build changes by chance.

Full reads, filtered counts and single updates of rows that are in memory,
the same work for both programs in alternating order. Loopback, made-up data.
A wrong full read beside writers is counted, any other wrong answer stops."""
import json, os, shutil, socket, statistics, struct, subprocess, sys, threading, time, urllib.request

PORT, ROWS = 16100, 250_000
IDS = ROWS * (ROWS + 1) // 2
WORK = os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def http(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", data, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=120) as answer:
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
        self.s = socket.create_connection(("127.0.0.1", PORT + 2), timeout=120)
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


number = 0


def whole():
    global number
    number += 1
    row = ask(f"SELECT COUNT(*) AS n, SUM(id) AS s FROM t WHERE v + {number} >= 0")[0]
    return row["n"] == ROWS and int(row["s"]) == IDS


def full(client, turn, connection):
    if not whole():
        raise RuntimeError("wrong full read")


def count(client, turn, connection):
    """2,500 of the rows by their value, never the same range twice."""
    global number
    number += 1
    low = number * 7919 % (ROWS - 2500) + 1
    row = ask(f"SELECT COUNT(*) AS n FROM t WHERE v >= {low * 1000} AND v < {(low + 2500) * 1000}")[0]
    if row["n"] != 2500:
        raise RuntimeError(f"wrong count {row}")


def main(turns, programs):
    results = {}
    for where, cores in [("memory", 1)]:
        for turn in range(turns):
            for name, program in (programs[turn % 4:] + programs[:turn % 4])[::1 if turn % 8 < 4 else -1]:
                process = start(program, where, cores)
                connection = Wire()
                connection.query("CREATE TABLE t (id INT PRIMARY KEY, v INT, txt TEXT)")
                for first in range(1, ROWS + 1, 500):
                    connection.query("INSERT INTO t (id, v, txt) VALUES " + ",".join(
                        f"({i}, {i * 1000}, 'some text of row {i}')" for i in range(first, first + 500)))
                done, wrong, step = 0, None, 0

                def show(what, result):
                    results.setdefault((where, cores, what), {})[turn, name] = result
                    print("TIME", json.dumps(dict(program=name, turn=turn, where=where, cores=cores, what=what,
                                                  **result, rss_mb=memory(process))), flush=True)

                def update(clients):
                    def work(client, turn, connection):
                        row = (step + turn * clients + client) * 7919 % ROWS + 1
                        connection.query(f"UPDATE t SET v = v + 1 WHERE id = {row}")
                    return work

                for state in ("new rows", "after updates"):
                    timed(process, 1, 2, full)
                    show(f"full read, {state}", timed(process, 1, 30, full))
                    show(f"UPDATE by key, 1 client, {state}", timed(process, 1, 5000, update(1)))
                    step += 5000
                    show(f"UPDATE by key, 4 clients, {state}", timed(process, 4, 2000, update(4)))
                    step += 8000
                done = step
                reads, stop = [], threading.Event()

                def reader():
                    while not stop.is_set():
                        reads.append(whole())

                other = threading.Thread(target=reader)
                other.start()
                result = timed(process, 4, 500, update(4))
                step += 2000
                stop.set()
                other.join()
                show("UPDATE by key, 4 clients, beside full reads",
                     dict(result, reads=len(reads), wrong_reads=reads.count(False)))
                done = step
                row = ask("SELECT COUNT(*) AS n, SUM(id) AS s, SUM(v) AS v FROM t")[0]
                got, want = (row["n"], int(row["s"]), int(row["v"])), (ROWS, IDS, IDS * 1000 + done)
                if got != want:
                    raise SystemExit(f"WRONG {got} {want}")
                if (where == "file") != os.path.exists(WORK + "/a.rdb") or os.path.exists(WORK + "/data"):
                    raise SystemExit(f"the rows are not where they should be: {os.listdir(WORK)}")
                process.kill()
                process.wait()
    print("\nSUMMARY: median of the pairs, then every pair. More p50 or CPU is slower, more per_s is faster.")
    for (where, cores, what), found in results.items():
        for field in ("p50_ms", "cpu_us", "per_s"):
            for new, old in (("new", "old"), ("new-b", "old-b"), ("old-b", "old"), ("new-b", "new")):
                pairs = [100 * (found[t, new][field] / found[t, old][field] - 1) for t in range(turns)]
                print(f"{what:44}{field:7}{new:>6} / {old:6}{statistics.median(pairs):7.2f}%  "
                      + " ".join(f"{p:6.1f}" for p in pairs))
    for (where, cores, what), found in results.items():
        if "beside" in what:
            for name in ("old", "old-b", "new", "new-b"):
                runs = [found[t, name] for t in range(turns)]
                print(f"{where:7}{cores} cores  {name}: {sum(r['wrong_reads'] for r in runs)} wrong of "
                      f"{sum(r['reads'] for r in runs)} full reads beside updates")
    print("END", flush=True)


main(int(sys.argv[1]), [a.split("=", 1) for a in sys.argv[2:]])
