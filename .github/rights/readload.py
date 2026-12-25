"""readload.py name=RED ...: one large load, and a table that is read without a pause while it is loaded and changed.

For each program a new server: 40 s of INSERTs of 500 rows into one table, then
240 s in which three clients read all of another table one after the other
without a pause while rows are added and changed at a fixed rate, then 20 s
without the reads. Loopback, made-up data."""
import http.client, json, os, re, shutil, subprocess, sys, threading, time, urllib.request

PROGRAMS = [a.split("=", 1) for a in sys.argv[1:]]
PORT, BASE, WORK = 16200, 200_000, os.path.abspath("work-read")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug"
NOTE = "abcdefghij" * 20
READ = int(os.environ.get("READ_SECONDS", "240"))


class Client:
    def ask(self, sql, path="/query"):
        # The server closes a connection after a number of requests, so each one gets its own.
        wire = http.client.HTTPConnection("127.0.0.1", PORT, timeout=600)
        wire.request("POST", path, json.dumps({"query": sql} if sql else {}), {"content-type": "application/json"})
        answer = wire.getresponse()
        text = answer.read()
        wire.close()
        if answer.status != 200:
            raise RuntimeError(f"{answer.status} {sql[:80]}: {text[:300]}")
        return json.loads(text)

    def number(self, sql):
        return self.ask(sql)["result"]["records"][0]["values"]["n"]


def start(red):
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    began = time.time()
    while time.time() - began < 300:
        try:
            Client().ask("SELECT 1 AS n")
            return process, round(time.time() - began, 1)
        except (OSError, RuntimeError):
            time.sleep(.05)
    raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-1500:])


def rows(table, first, count):
    return f"INSERT INTO {table} (id, grp, amount, note) VALUES " + ",".join(
        f"({i}, {i % 100}, 0, '{NOTE}')" for i in range(first, first + count))


def metric(name):
    text = urllib.request.urlopen(f"http://127.0.0.1:{PORT}/metrics", timeout=60).read().decode()
    found = re.findall(rf"^{name} (\d+)", text, re.M)
    return int(found[0]) if found else -1


def files():
    return {f: round(os.path.getsize(os.path.join(d, f)) / 1e6) for d, _, fs in os.walk(WORK) for f in fs
            if os.path.getsize(os.path.join(d, f)) > 2e6}


class Load:
    """Threads that send statements; the rows done in each second and the longest wait."""

    def __init__(self, table, first, threads, rate=None, update_every=0):
        self.table, self.next, self.rate, self.update_every = table, first, rate, update_every
        self.lock, self.stop, self.done, self.waits, self.failed = threading.Lock(), False, 0, [], []
        self.began, self.sent = time.time(), 0
        self.threads = [threading.Thread(target=self.work, args=(k,)) for k in range(threads)]
        for thread in self.threads:
            thread.start()

    def work(self, k):
        client, turn = Client(), 0
        while not self.stop:
            turn += 1
            with self.lock:
                if self.rate and self.sent > self.rate * (time.time() - self.began):
                    first = None
                else:
                    first, self.next, self.sent = self.next, self.next + 500, self.sent + 500
            if first is None:
                time.sleep(.005)
                continue
            began = time.time()
            try:
                client.ask(rows(self.table, first, 500))
                if self.update_every and turn % self.update_every == 0:
                    at = (first * 7919) % BASE
                    client.ask(f"UPDATE {self.table} SET amount = amount + 1 WHERE id >= {at} AND id < {at + 100}")
            except Exception as error:
                self.failed.append(str(error)[:300])
                client = Client()
                time.sleep(.2)
                continue
            with self.lock:
                self.done += 500
                self.waits.append(time.time() - began)

    def end(self):
        self.stop = True
        for thread in self.threads:
            thread.join()


def watch(load, seconds):
    steps, last = [], load.done
    start_at = time.time()
    for second in range(1, seconds + 1):
        time.sleep(max(0, start_at + second - time.time()))
        steps.append(load.done - last)
        last = load.done
    five = min(sum(steps[i:i + 5]) for i in range(len(steps) - 4)) // 5
    return steps, dict(per_s=sum(steps) // seconds, worst_second=min(steps), worst_5s=five)


def holds(since):
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]
    part = lines[since:]
    held = [int(m[1]) for l in part if "checkpoint held writers" in l and (m := re.search(r"held_ms=(\d+)", l))]
    count = lambda text: sum(text in l for l in part)
    return len(lines), dict(saves=len(held), longest_ms=max(held, default=0), held_ms=sum(held), over_300=sum(h > 300 for h in held),
                            left_for_a_reader=count("checkpoint defers a collection a reader holds"), whole_copies=count("republishes a whole collection"),
                            log_cut=sum("phase ended" in l and "wal_truncate" in l for l in part), warned=count("a long read keeps the WAL"))


for turn, (name, red) in enumerate(PROGRAMS):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    print("PROGRAM", turn, name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip()[:120], flush=True)
    process, _ = start(red)
    client = Client()
    for table in ("load", "seen"):
        client.ask(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    for first in range(0, BASE, 1000):
        client.ask(rows("seen", first, 1000))
    client.ask("", "/checkpoint")
    time.sleep(2)
    read, _ = holds(0)

    load = Load("load", 0, 4)
    time.sleep(2)
    steps, result = watch(load, 40)
    load.end()
    client.ask("", "/checkpoint")
    read, held = holds(read)
    print("CASE", turn, name, "one large load", json.dumps(result | dict(longest_wait_ms=round(max(load.waits) * 1000), failed=load.failed[:2]) | held), files(), flush=True)
    print("  rows in each second", steps, flush=True)
    loaded = load.next

    stop, scans = threading.Event(), []

    def scan():
        reader = Client()
        while not stop.is_set():
            began = time.time()
            reader.number("SELECT COUNT(*) AS n FROM seen WHERE note LIKE '%zz%'")
            scans.append(time.time() - began)

    readers = [threading.Thread(target=scan) for _ in range(3)]
    for k, reader in enumerate(readers):
        reader.start()
        time.sleep(.3)
    load = Load("seen", BASE, 4, rate=4000, update_every=4)
    kept, watching = [], True

    def size():
        while watching:
            kept.append((round(metric("reddb_checkpoint_deferred_wal_bytes") / 1e6), max([v for f, v in files().items() if "wal" in f.lower()], default=0)))
            time.sleep(10)

    sizes = threading.Thread(target=size)
    sizes.start()
    steps, result = watch(load, READ)
    watching = False
    sizes.join()
    read, held = holds(read)
    print("CASE", turn, name, "beside reads without a pause", json.dumps(result | dict(longest_wait_ms=round(max(load.waits) * 1000), waits_over_300ms=sum(w > .3 for w in load.waits),
          scans=len(scans), scan_s=[round(sorted(scans)[int(len(scans) * p)], 2) for p in (.5, .95)], failed=load.failed[:2]) | held), files(), flush=True)
    print("  rows in each second", steps, flush=True)
    print("  every 10 s, MB of log kept for a reader and size of the log", kept, flush=True)
    stop.set()
    for reader in readers:
        reader.join()
    steps, result = watch(load, 20)
    load.end()
    client.ask("", "/checkpoint")
    read, held = holds(read)
    print("CASE", turn, name, "after the reads", json.dumps(result | held), files(), flush=True)
    want = (loaded, load.next)
    got = tuple(client.number(f"SELECT COUNT(*) AS n FROM {table}") for table in ("load", "seen"))
    amount = client.number("SELECT SUM(amount) AS n FROM seen")
    process.kill()
    process.wait()
    process, took = start(red)
    client = Client()
    after = tuple(client.number(f"SELECT COUNT(*) AS n FROM {table}") for table in ("load", "seen"))
    good = not load.failed and tuple(map(int, got)) == want == tuple(map(int, after)) and int(amount) == int(client.number("SELECT SUM(amount) AS n FROM seen"))
    print("ROWS", turn, name, "good" if good else f"WRONG want {want} got {got} after a kill {after}", "start after a kill", took, "s", flush=True)
    log = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:260] for l in open(WORK + "/log", errors="replace")]
    print("LOG", *[l for l in log if " WARN " in l or " ERROR " in l][-12:], sep="\n  ", flush=True)
    process.kill()
    process.wait()
    os.makedirs("whole2", exist_ok=True)
    shutil.copy(WORK + "/log", f"whole2/read-{time.strftime('%H%M%S')}-{turn}-{name}.log")
print("END", flush=True)
