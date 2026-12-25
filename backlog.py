"""backlog.py <red> <name> <rows> <updates per second> <seconds> <server cores>

Single-row UPDATEs by key at a fixed rate, next to clients that read by key as fast as they can.
Every 10 seconds: the old row versions left, the file size, the rate reached and the wait of the UPDATEs.
"""
import json, multiprocessing as mp, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time, urllib.request

RED, NAME = os.path.abspath(sys.argv[1]), sys.argv[2]
ROWS, RATE, SECONDS, CORES = int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]), sys.argv[6]
WIRE, HTTP = 15050, 15000
ORDER = os.environ.get('ORDER')
WRITERS, THREADS, READERS = 4, 6, int(os.environ.get('READERS', 2))


class Wire:
    def __init__(self):
        self.n, self.s = 0, socket.create_connection(("127.0.0.1", WIRE), timeout=120)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "backlog"}).encode())
        self.receive()
        self.send(0x13, b"{}")
        self.receive()

    def send(self, kind, body):
        self.n += 1
        self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)

    def some(self, n):
        out = bytearray()
        while len(out) < n:
            got = self.s.recv(n - len(out))
            if not got:
                raise EOFError
            out += got
        return bytes(out)

    def receive(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16))
        return kind, self.some(size - 16)

    def ask(self, sql):
        text = sql.encode()
        self.send(0x28, struct.pack("<I", len(text)) + text + struct.pack("<I", 0))
        kind, body = self.receive()
        answer = json.loads(body)
        if kind != 2 or answer.get("ok") is False or answer.get("error"):
            raise RuntimeError(body[:400])
        return [r.get("values", r) for r in answer.get("result", {}).get("records", [])]


def write(number, begin, waits):
    """One process with THREADS connections. Each has its own times, so a late answer does not lower the rate."""
    def work(thread):
        w = Wire()
        step = WRITERS * THREADS / RATE
        slot, mine = number * THREADS + thread, []
        k, due = slot, begin + slot / RATE
        while due < begin + SECONDS:
            time.sleep(max(0, due - time.time()))
            sent = time.time()
            key = random.randrange(ROWS) if ORDER == "random" else k * 7919 % ROWS
            w.ask(f"UPDATE t SET n = n + 1 WHERE id = {key + 1}")
            mine.append((round(sent - begin, 3), round((time.time() - sent) * 1000, 2)))
            k += WRITERS * THREADS
            due += step
        waits.put(mine)

    threads = [threading.Thread(target=work, args=(t,)) for t in range(THREADS)]
    [t.start() for t in threads]
    [t.join() for t in threads]


def read(number, begin):
    w, k = Wire(), number
    while time.time() < begin + SECONDS:
        w.ask(f"SELECT n FROM t WHERE id = {k * 104729 % ROWS + 1}")
        k += READERS


def stolen():
    """Milliseconds that the host took from core 0, and that this machine used it."""
    f = [int(x) * 10 for x in open("/proc/stat").readlines()[1].split()[1:]]
    return f[7], sum(f[:3]) + sum(f[5:7])


def get(path):
    return urllib.request.urlopen(f"http://127.0.0.1:{HTTP}{path}", timeout=60).read().decode()


def stored(w):
    """The rows of the table with every old version that is still there."""
    return int(w.ask("SELECT entities FROM red.collections WHERE name = 't'")[0]["entities"])


def main():
    os.sched_setaffinity(0, set(range(os.cpu_count())) - {0} if CORES == "0" else set(range(os.cpu_count())))
    folder = tempfile.mkdtemp()
    log = open("server.log", "ab")
    p = subprocess.Popen(["taskset", "-c", CORES, RED, "server", "--http", "--http-bind", f"127.0.0.1:{HTTP}", "--wire-bind", f"127.0.0.1:{WIRE}",
                          "--path", folder + "/data.rdb", "--no-auth"], stdout=log, stderr=log)
    for _ in range(600):
        try:
            w = Wire()
            break
        except (OSError, EOFError):
            time.sleep(0.1)
    w.ask("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)")
    for a in range(1, ROWS + 1, 1000):
        w.ask("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, 'note {i}')" for i in range(a, min(a + 1000, ROWS + 1))))
    if os.environ.get("CLEANUP") == "off":
        w.ask("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
    print(NAME, "stored after the load:", stored(w), flush=True)
    time.sleep(3)
    begin, waits = time.time() + 2, mp.Queue()
    jobs = [mp.Process(target=write, args=(n, begin, waits)) for n in range(WRITERS)] + [mp.Process(target=read, args=(n, begin)) for n in range(READERS)]
    [j.start() for j in jobs]
    samples, before = [], stolen()
    for at in range(10, SECONDS + 1, 10):
        time.sleep(max(0, begin + at - time.time()))
        size = sum(os.path.getsize(os.path.join(d, f)) for d, _, names in os.walk(folder) for f in names)
        shed = [line.split()[-1] for line in get("/metrics").splitlines() if line.startswith("reddb_governor_background_shed ")]
        samples.append(dict(at=at, old=stored(w) - ROWS, mb=round(size / 1e6), busy=shed))
        print(NAME, json.dumps(samples[-1]), flush=True)
    after = stolen()
    mine = [x for _ in range(WRITERS * THREADS) for x in waits.get()]
    [j.join() for j in jobs]
    done = len(mine)
    total = int(w.ask("SELECT SUM(n) AS s FROM t")[0]["s"])
    count = int(w.ask("SELECT COUNT(*) AS c FROM t")[0]["c"])
    if total != done or count != ROWS:
        raise RuntimeError(f"WRONG: {done} updates confirmed, sum {total}, {count} rows")
    if os.environ.get("CLEANUP") == "off" and samples[-1]["old"] < done * 0.9:
        raise RuntimeError(f"the count misses old versions: {samples[-1]} after {done} updates")
    ms = sorted(m for _, m in mine)
    part = lambda a, b: [s["old"] for s in samples if a < s["at"] <= b]
    mean = lambda v: round(sum(v) / max(1, len(v)))
    line = dict(name=NAME, rows=ROWS, rate=RATE, cores=CORES, reached=round(done / SECONDS), old_minute_2=mean(part(60, 120)), old_last_minute=mean(part(SECONDS - 60, SECONDS)),
                old_most=max(s["old"] for s in samples), mb_minute_2=mean([s["mb"] for s in samples if 60 < s["at"] <= 120]), mb_end=samples[-1]["mb"],
                busy_samples=sum(s["busy"] == ["1"] for s in samples), samples=len(samples),
                stolen_ms=after[0] - before[0], used_ms=after[1] - before[1], median_ms=ms[done // 2], p99_ms=ms[done * 99 // 100], p999_ms=ms[done * 999 // 1000], longest_ms=ms[-1])
    print("RESULT", json.dumps(line), flush=True)
    open("backlog.jsonl", "a").write(json.dumps(line) + "\n")
    p.send_signal(signal.SIGTERM)
    p.wait(120)
    shutil.rmtree(folder)


if __name__ == "__main__":
    main()
