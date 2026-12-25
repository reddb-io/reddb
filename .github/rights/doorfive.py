"""doorload.py name=RED ...: ten minutes of reads of a whole table that overlap, beside writes and reads by key.

Made-up data on loopback."""
import http.client, json, os, re, shutil, subprocess, sys, threading, time, urllib.request

PROGRAMS = [a.split("=", 1) for a in sys.argv[1:]]
PORT, BASE, WORK = 16200, 200_000, os.path.abspath("work-read")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb::checkpoint=debug,reddb_server::storage::unified::store::impl_pages=debug"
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
                            left_for_a_reader=count("checkpoint defers a collection"), whole_copies=count("republishes a whole collection"),
                            log_cut=sum("phase ended" in l and "wal_truncate" in l for l in part), warned=count("a long read keeps the WAL"))


SECONDS = int(os.environ.get("DOOR_SECONDS", "600"))
RATE = int(os.environ.get("DOOR_RATE", "6000"))
ROWS = 600_000
SCANS = int(os.environ.get("DOOR_SCANS", "3"))
ALONE = float(os.environ.get("DOOR_ALONE", "1.3"))
TITLE = os.environ.get("DOOR_TITLE", "ten minutes")


def log_size():
    return max([v for f, v in files().items() if "wal" in f.lower()], default=0)


def spread(waits):
    order = sorted(waits)
    return dict(number=len(order), median_ms=round(order[len(order) // 2] * 1000, 1), p99_ms=round(order[int(len(order) * .99)] * 1000, 1), longest_ms=round(order[-1] * 1000))


for turn, (name, red) in enumerate(PROGRAMS):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    print("PROGRAM", turn, name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip()[:120], flush=True)
    process, _ = start(red)
    client = Client()
    client.ask("CREATE TABLE seen (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    for first in range(0, ROWS, 1000):
        client.ask(rows("seen", first, 1000))
    client.ask("", "/checkpoint")
    time.sleep(2)
    # One read alone should take about 1.6 s; three beside writes then take 2 to 4 s.
    parts, alone = 1, 0
    while parts < 400:
        text = "SELECT COUNT(*) AS n FROM seen WHERE " + " OR ".join(f"note LIKE '%zz{k}%'" for k in range(parts))
        began = time.time()
        client.number(text)
        alone = time.time() - began
        if alone >= ALONE:
            break
        parts = max(parts + 1, min(parts * 4, int(parts * ALONE * 1.2 / max(alone, .01))))
    plain = []
    for _ in range(15):
        began = time.time()
        client.number("SELECT COUNT(*) AS n FROM seen WHERE note LIKE '%zz%'")
        plain.append(time.time() - began)
    print("PLAIN", turn, name, "full read alone, half ms", round(sorted(plain)[7] * 1000, 1), "best", round(min(plain) * 1000, 1), flush=True)
    print("  one read alone", round(alone, 2), "s with", parts, "conditions", flush=True)
    seen, _ = holds(0)
    stop, scans, keys, writes, failed, changed, lock = threading.Event(), [], [], [], [], [0], threading.Lock()
    began_all = time.time()

    def guard(work):
        def run(k):
            while not stop.is_set():
                try:
                    work(k)
                except Exception as error:
                    failed.append(str(error)[:300])
                    time.sleep(.2)
        return run

    def scan(k):
        began = time.time()
        Client().number(text)
        scans.append((began - began_all, time.time() - began))

    def by_key(k):
        began = time.time()
        Client().ask(f"SELECT amount FROM seen WHERE id = {(len(keys) * 7919) % ROWS}")
        keys.append(time.time() - began)
        time.sleep(.02)

    def write(k):
        with lock:
            due = changed[0] <= RATE * (time.time() - began_all)
            at, changed[0] = changed[0], changed[0] + (200 if due else 0)
        if not due:
            time.sleep(.005)
            return
        first = (at * 37) % ROWS
        began = time.time()
        Client().ask(f"UPDATE seen SET amount = amount + 1 WHERE id >= {first} AND id < {first + 200}")
        writes.append(time.time() - began)

    threads = [threading.Thread(target=guard(work), args=(k,)) for work, number in ((scan, SCANS), (by_key, 2), (write, 4)) for k in range(number)]
    for thread in threads:
        thread.start()
        time.sleep(.3)
    sizes, kept = [], []
    for second in range(SECONDS):
        time.sleep(max(0, began_all + second + 1 - time.time()))
        sizes.append(log_size())
        if second % 20 == 0:
            kept.append((sizes[-1], int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{process.pid}/status").read())[1]) // 1000))
    done = len(writes) * 200
    stop.set()
    for thread in threads:
        thread.join()
    seen, held = holds(seen)
    length = [s for _, s in scans]
    print("CASE", turn, name, TITLE, json.dumps(dict(rows_changed_per_s=done // SECONDS, write=spread(writes), key=spread(keys), scan=spread(length),
          log_largest_mb=max(sizes), log_last_mb=sizes[-1], failed=len(failed), errors=failed[:2]) | held), flush=True)
    print("  every 20 s, MB of the log and of memory", kept, flush=True)
    print("  the longest reads: at second, seconds", sorted(((round(a), round(s, 1)) for a, s in scans), key=lambda x: -x[1])[:12], flush=True)
    client = Client()
    total = int(client.number("SELECT SUM(amount) AS n FROM seen"))
    process.kill()
    process.wait()
    process, took = start(red)
    after = int(Client().number("SELECT SUM(amount) AS n FROM seen"))
    print("ROWS", turn, name, "good" if total == after == len(writes) * 200 else f"WRONG {len(writes) * 200} {total} {after}", "start after a kill", took, "s", flush=True)
    whole = [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]
    door = [l for l in whole if "wait_for_last_scans" in l]
    print("DOOR", turn, name, "shut", len(door), "times;", *[l.strip()[:200] for l in door[:3]], sep="\n  ", flush=True)
    log = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:260] for l in open(WORK + "/log", errors="replace")]
    print("LOG", *[l for l in log if " WARN " in l or " ERROR " in l][-8:], sep="\n  ", flush=True)
    process.kill()
    process.wait()
    os.makedirs("whole2", exist_ok=True)
    shutil.copy(WORK + "/log", f"whole2/door-{time.strftime('%H%M%S')}-{turn}-{name}.log")
print("END", flush=True)
