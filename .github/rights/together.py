"""together.py CLIENT name=RED ...: how long writers wait when many tables are due in one save.

16 tables that grow together, saved with 12,500 or 22,000 rows; 1 table; one growing table beside 200 of 1,300 rows.
One-row INSERTs, 48 connections, loopback, made-up data, 3 cores for the server."""
import calendar, glob, json, os, re, secrets, shutil, signal, statistics, subprocess, sys, threading, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[2:]]
PORT, WORK = 16100, os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug,reddb::checkpoint=debug"


def http(path, body=None, wait=600):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=wait) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


MEMORY, ROLE, PID, SAMPLES = {}, [], [], []


def replica(red):
    """Beside the primary, outside of the folder whose log is measured."""
    os.makedirs(WORK + "-replica", exist_ok=True)
    log = open(WORK + "-replica/log", "ab")
    return subprocess.Popen(["taskset", "-c", "3", os.path.abspath(red), "server", f"--path={WORK}-replica/b.rdb", "--no-auth", "--role", "replica", "--primary-addr", f"http://127.0.0.1:{PORT + 1}",
                             "--http-bind", f"127.0.0.1:{PORT + 10}", "--grpc-bind", f"127.0.0.1:{PORT + 11}", "--wire-bind", f"127.0.0.1:{PORT + 12}"], env=ENV, stdout=log, stderr=log, cwd=WORK + "-replica")


def replica_rows(tables, want, wait):
    """Seconds until the replica has as many rows as the primary, or what it has."""
    began, have = time.time(), None
    while time.time() - began < wait:
        try:
            have = 0
            for n in range(tables):
                request = urllib.request.Request(f"http://127.0.0.1:{PORT + 10}/query", json.dumps({"query": f"SELECT COUNT(*) AS n FROM t{n}"}).encode(), {"content-type": "application/json"})
                with urllib.request.urlopen(request, timeout=60) as answer:
                    have += int(json.loads(answer.read())["result"]["records"][0]["values"]["n"])
            if have == want:
                return round(time.time() - began, 1)
        except Exception as error:
            have = str(error)[:80]
        time.sleep(1)
    return f"NOT EQUAL {have} of {want}"


def start(red, table):
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth", *ROLE, "--http-handler-timeout-ms=600000", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV | MEMORY, stdout=log, stderr=log, cwd=WORK)
    PID.append(process.pid)
    perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock", "-F", "499", "-g", "-p", str(process.pid), "-o", f"perf-{len(PID)}.data"]) if table else None
    for _ in range(3000):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            if table:
                ask("SELECT id FROM t0 WHERE id = 1")
            if perf:
                perf.send_signal(signal.SIGINT)
                perf.wait()
            return process
        except (OSError, SystemExit):
            time.sleep(.1)
    raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-1500:])


def log_mb():
    """The write-ahead log: every file beside the data file that is not a data or lock file."""
    found = {}
    for d, _, files in os.walk(WORK):
        for f in files:
            if "wal" in f.lower() or "wal" in d.lower():
                try:
                    found[f] = os.path.getsize(os.path.join(d, f)) / 1e6
                except OSError:
                    pass
    return sum(found.values())


class Watch(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.longest, self.on = 0, True
        self.start()

    def run(self):
        """Every 100 ms: the time, what the server has written, its log and its file."""
        while self.on:
            now = time.time()
            log = log_mb()
            self.longest = max(self.longest, log)
            try:
                written = int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{PID[-1]}/io").read(), re.M).group(1)) / 1e6
                SAMPLES.append((now, written, log, os.path.getsize(WORK + "/a.rdb") / 1e6))
            except (OSError, AttributeError):
                pass
            time.sleep(max(.01, .1 - (time.time() - now)))

    def end(self):
        self.on = False
        self.join()
        return round(self.longest)


def lines():
    return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]


def saves(since):
    all_ = lines()
    held = [int(m.group(1)) for l in all_[since:] if "checkpoint held writers" in l and (m := re.search(r"held_ms=(\d+)", l))]
    copies = sum("a whole collection is copied" in l for l in all_[since:])
    parts = {}
    for l in all_[since:]:
        if "checkpoint held writers" in l:
            for part, ms in re.findall(r"(\w+)_ms=(\d+)", l):
                if part != "held":
                    parts[part] = parts.get(part, 0) + int(ms)
        elif "checkpoint catalog barriers" in l:
            for part, ms in re.findall(r"(\w+)_ms=(\d+)", l):
                parts["barrier " + part] = parts.get("barrier " + part, 0) + int(ms)
    return len(all_), dict(saves=len(held), copies=copies, held_ms=sum(held), longest_hold_ms=max(held, default=0), parts_ms={k: v for k, v in parts.items() if v})


def slow(rates):
    """The middle speed, the worst second, the worst 5 seconds, and the most seconds in a row below a third of the middle speed."""
    middle, longest, now = statistics.median(rates), 0, 0
    for rate in rates:
        now = now + 1 if rate < middle / 3 else 0
        longest = max(longest, now)
    return dict(middle=round(middle), worst_s=min(rates), worst_5s=round(min(sum(rates[i:i + 5]) / 5 for i in range(max(1, len(rates) - 4)))), slow_s=longest)


def client(seconds, rows, first, tables, kind="0,100"):
    out = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, "48", "2", str(seconds), str(rows), str(first), str(tables)],
                         env=dict(ENV, TOKEN="", FORM="$1", TENTHS=os.path.abspath("tenths.txt")), capture_output=True, text=True).stdout.splitlines()
    counts = [int(l) for l in out if l.strip().isdigit()]
    done = json.loads(out[-1])
    rates = [b - a for a, b in zip(counts, counts[1:])]
    print("  SECONDS", rates, flush=True)
    return dict(per_s=round((counts[-1] - counts[0]) / seconds), slow=slow(rates), **{k: done[k] if isinstance(done[k], (int, float)) else max(done[k]) for k in ("p99_us", "p999_us", "longest_us", "random_us")}), done["all"]


def moment(line):
    return calendar.timegm(time.strptime(line[:19], "%Y-%m-%dT%H:%M:%S")) + float("0" + line[19:line.index("Z")])


def timeline(since, to):
    """Writes the time line to a file, and says what happened while the writers stood still, and what the saves cost."""
    ticks = [tuple(map(int, l.split())) for l in open("tenths.txt")]
    ticks = [(t / 1000, n) for t, n in ticks]
    rates = [(a[0], b[0], (b[1] - a[1]) / (b[0] - a[0])) for a, b in zip(ticks, ticks[1:]) if b[0] > a[0]]
    if len(rates) < 100:
        return {}
    begin, end = ticks[0][0], ticks[-1][0]
    middle = statistics.median(r for _, _, r in rates)
    events, holds = [], []
    for l in lines()[since:]:
        if not re.match(r"\d{4}-\d\d-\d\dT", l):
            continue
        at = moment(l)
        if not begin - 5 <= at <= end:
            continue
        if m := re.search(r"checkpoint held writers.*?held_ms=(\d+)", l):
            holds.append((at - int(m[1]) / 1000, at))
            events.append((at - int(m[1]) / 1000, f"HOLD {int(m[1])} ms: " + " ".join(f"{k}={v}" for k, v in re.findall(r"(\w+)_ms=(\d+)", l) if k != "held" and int(v))))
        elif m := re.search(r'checkpoint progress phase="(\w+)"', l):
            events.append((at, m[1]))
        elif m := re.search(r"whole collection is copied.*?collection=(\S+) rows=(\d+) reason=(.*)", l):
            events.append((at, f"copy of {m[1]}, {m[2]} rows: {m[3].strip()[:60]}"))
        elif m := re.search(r"republishes a whole collection.*", l):
            events.append((at, m[0].strip()[:140]))
        elif "DIAG" in l or "catalog barriers" in l:
            events.append((at, l[27:].strip()[:260]))
    events.sort()
    samples = [s for s in SAMPLES if begin - 1 <= s[0] <= end + 1]
    with open(to, "w") as out:
        e = s = 0
        for a, b, rate in rates:
            while s + 1 < len(samples) and samples[s + 1][0] <= b:
                s += 1
            wrote = samples[s] if samples else (0, 0, 0, 0)
            print(f"{b - begin:7.1f} s {rate:7.0f}/s  written {wrote[1]:8.1f} MB  log {wrote[2]:6.1f} MB  file {wrote[3]:7.1f} MB", file=out)
            while e < len(events) and events[e][0] <= b:
                print(f"            {events[e][0] - begin:8.3f} {events[e][1]}", file=out)
                e += 1
    quiet, now = [], None
    for a, b, rate in rates:
        if rate < middle / 3:
            now = (now[0], b) if now else (a, b)
        elif now:
            quiet.append(now)
            now = None
    quiet += [now] if now else []
    quiet = [q for q in quiet if q[1] - q[0] >= .3]
    print(f"  QUIET {len(quiet)} times 0.3 s or more, {sum(b - a for a, b in quiet):.1f} s together; the longest:", flush=True)
    for a, b in sorted(sorted(quiet, key=lambda q: q[0] - q[1])[:8]):
        n = sum(r * (y - x) for x, y, r in rates if a <= x < b)
        inside = [f"{h0 - begin:.2f}-{h1 - begin:.2f}" for h0, h1 in holds if h1 > a and h0 < b and h1 - h0 >= .02]
        phases = [f"{t - begin:.2f} {text[:70]}" for t, text in events if a - .3 <= t < b and not text.startswith(("HOLD", "copy of", "DIAG"))]
        print(f"    {a - begin:6.1f}-{b - begin:6.1f} s, {n:.0f} statements, holds {inside or 'NONE'}, at that time {phases[:6]}", flush=True)
    parts = []
    for start in range(0, int(end - begin), 30):
        within = [x for x in samples if begin + start <= x[0] < begin + start + 30]
        saves = [h for h in holds if begin + start <= h[1] < begin + start + 30]
        if len(within) > 1:
            mb = within[-1][1] - within[0][1]
            parts.append(dict(at_s=start, saves=len(saves), held_ms=round(1000 * sum(b - a for a, b in saves)), written_mb=round(mb), log_mb=round(max(x[2] for x in within)), file_mb=round(within[-1][3]),
                              rows=round(sum(r * (y - x) for x, y, r in rates if begin + start <= x < begin + start + 30))))
    print("  EACH 30 S", json.dumps(parts), flush=True)
    return dict(quiet_s=round(sum(b - a for a, b in quiet), 1), longest_quiet_s=round(max((b - a for a, b in quiet), default=0), 1))


NOTE = secrets.token_hex(100)


def insert(name, first, rows):
    return f"INSERT INTO {name} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{i:010}{NOTE[10:]}')" for i in range(first, first + rows))


def table(name, rows):
    ask(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    for first in range(1, rows + 1, 500):
        ask(insert(name, first, min(500, rows + 1 - first)))


CASES = {
    "16 tables, saved at 12,500": dict(tables=16, rows=12_500, small=0),
    "16 tables, saved at 22,000": dict(tables=16, rows=22_000, small=0),
    "1 table, saved at 22,000": dict(tables=1, rows=22_000, small=0),
    "1 table and 200 of 1,300": dict(tables=1, rows=22_000, small=200),
    "1 table of 400,000": dict(tables=1, rows=400_000, small=0),
    "16 tables, 75/15/10": dict(tables=16, rows=12_500, small=0, kind="15,10"),
    "16 tables, UPDATE": dict(tables=16, rows=12_500, small=0, kind="100,0"),
    "1 table of 400,000, 1 GiB": dict(tables=1, rows=400_000, small=0, memory=1024),
    "16 tables of 22,000, 1 GiB": dict(tables=16, rows=22_000, small=0, memory=1024),
    "primary, 1 table of 400,000": dict(tables=1, rows=400_000, small=0, primary=True),
    "primary, 16 tables of 22,000": dict(tables=16, rows=22_000, small=0, primary=True),
    "beside UPDATEs of 200,000": dict(tables=1, rows=22_000, small=0, big=600_000),
}
LONG = {"16 tables of 12,500, 5 minutes": dict(tables=16, rows=12_500, small=0, seconds=300, no_hand=True),
        "1 table of 12,500, 10 minutes": dict(tables=1, rows=12_500, small=0, seconds=600, no_hand=True)}
SLOW = {"16 tables of 12,500, 5 minutes": LONG["16 tables of 12,500, 5 minutes"],
        "16 tables, UPDATE, 5 minutes": dict(tables=16, rows=12_500, small=0, kind="100,0", seconds=300, no_hand=True),
        "16 of 22,000, 1 GiB, 5 minutes": dict(tables=16, rows=22_000, small=0, memory=1024, seconds=300, no_hand=True)}
if os.environ.get("CASES") == "long":
    CASES = LONG
CASES = {"16 tables, UPDATE": dict(tables=16, rows=12_500, small=0, kind="100,0", seconds=30, no_hand=True),
         "16 tables, INSERT": dict(tables=16, rows=12_500, small=0, seconds=30, no_hand=True),
         "1 table, UPDATE": dict(tables=1, rows=200_000, small=0, kind="100,0", seconds=30, no_hand=True)}
found = {}
names = [n for n, _ in PROGRAMS]
for turn, (name, red) in enumerate(PROGRAMS):
    for number, (case, c) in enumerate(CASES.items()):
        shutil.rmtree(WORK, True)
        os.makedirs(WORK)
        MEMORY.clear()
        if "memory" in c:
            MEMORY["REDDB_MEMORY_BUDGET"] = str(c["memory"] * 1024 * 1024)
        ROLE[:] = ["--role", "primary"] if "primary" in c else []
        process = start(red, False)
        shutil.rmtree(WORK + "-replica", True)
        follower = replica(red) if "primary" in c else None
        for n in range(c.get("big", 0) // 200_000):
            table(f"big{n}", 1) if n == 0 else None
            for first in range(n * 200_000 + 2, (n + 1) * 200_000 + 2, 5_000):
                ask(insert("big0", first, 5_000))
        for n in range(c["tables"]):
            table(f"t{n}", c["rows"])
        for n in range(c["small"]):
            table(f"s{n}", 1_000)
        http("/checkpoint", {})
        for n in range(c["small"]):
            ask(insert(f"s{n}", 1_001, 300))
        read = saves(0)[0]
        SAMPLES.clear()
        watch = Watch()
        stop, large = threading.Event(), []

        def statements():
            at = 0
            while not stop.is_set():
                began = time.time()
                ask(f"UPDATE big0 SET amount = amount + 1 WHERE id >= {at * 200_000 + 2} AND id < {(at + 1) * 200_000 + 2}")
                large.append(round(time.time() - began, 1))
                at = (at + 1) % (c["big"] // 200_000)
                stop.wait(2)

        beside_it = threading.Thread(target=statements, daemon=True)
        if "big" in c:
            beside_it.start()
        kind = c.get("kind", "0,100")
        result, all_ = client(c.get("seconds", 60), c["rows"], c["rows"] + 1, c["tables"], kind)
        stop.set()
        if "big" in c:
            beside_it.join()
            result["large_s"] = large
        result["log_mb"] = watch.end()
        os.makedirs("whole", exist_ok=True)
        result |= timeline(read, f"whole/{turn}-{name}-{number}-timeline.log")
        triggers = [re.findall(r"(trigger_\w+|copy_waits|copy_wait_ms_total)=(\d+)", l) for l in lines()[read:] if "delta checkpoint completed" in l]
        if triggers:
            result["what_asked"] = {k: int(v) for k, v in triggers[-1] if int(v)}
        time.sleep(3)
        result["saves"] = saves(read)[1]
        waits = [m.groups() for l in lines()[read:] if (m := re.search(r"copy_waits=(\d+) copy_wait_ms_max=(\d+) copy_wait_ms_total=(\d+)", l))]
        result["copy_waits"] = dict(zip(("statements", "longest_ms", "all_ms"), map(int, waits[-1]))) if waits else None
        new = [re.sub(r"^(\S+)\s+(DEBUG|INFO|WARN)\s+\S+", r"\1", l) for l in lines()[read:]]
        first_save = [l.strip()[11:240] for l in new if "held writers" in l and int(re.search(r"held_ms=(\d+)", l).group(1)) >= 50 or "republishes a whole" in l and "red." not in l][:6]
        for _ in range(40):
            if log_mb() >= 350:
                break
            more, n = client(4, c["rows"], c["rows"] + 1 + all_, c["tables"], kind)
            all_ += n
        if "no_hand" in c:
            result["before_the_kill"] = dict(log_mb=round(log_mb()), file_mb=round(os.path.getsize(WORK + "/a.rdb") / 1e6))
            process.send_signal(signal.SIGKILL)
        elif turn < 2:
            # A save by hand beside the same load, then a kill.
            mark, answer = saves(0)[0], {}

            def by_hand():
                time.sleep(4)
                began = time.time()
                http("/checkpoint", {})
                answer["took_s"] = round(time.time() - began, 1)

            hand = threading.Thread(target=by_hand)
            hand.start()
            beside, more = client(15, c["rows"], c["rows"] + 1 + all_, c["tables"], kind)
            hand.join()
            all_ += more
            time.sleep(1)
            result["by_hand"] = dict(answer, longest_hold_ms=saves(mark)[1]["longest_hold_ms"], longest_us=beside["longest_us"])
            process.send_signal(signal.SIGKILL)
        else:
            began = time.time()
            process.send_signal(signal.SIGTERM)
        process.wait()
        if turn >= 2 and "no_hand" not in c:
            result["shutdown_s"] = round(time.time() - began, 1)
        began = time.time()
        process = start(red, True)
        result["start_s"] = round(time.time() - began, 1)
        rows = sum(int(ask(f"SELECT COUNT(*) AS n FROM t{n}")[0]["n"]) for n in range(c["tables"]))
        if follower:
            result["replica_equal_after_s"] = replica_rows(c["tables"], rows, 240)
            follower.kill()
            follower.wait()
            os.makedirs("whole", exist_ok=True)
            shutil.copy(WORK + "-replica/log", f"whole/{turn}-{name}-{number}-replica.log")
        # The load sent all_ rows; those of the last instant may or may not have an answer.
        expected = c["tables"] * c["rows"] + (all_ if kind == "0,100" else 0)
        small = {int(ask(f"SELECT COUNT(*) AS n FROM s{n}")[0]["n"]) for n in range(c["small"])}
        result["rows_missing"] = expected - rows
        ok = rows >= expected and small <= {1_300}
        if "big" in c:
            big = ask("SELECT COUNT(*) AS n, SUM(amount) AS s FROM big0")[0]
            ok = ok and int(big["n"]) == c["big"] + 1 and int(big["s"]) == 200_000 * len(large)
            result["big"] = big
        found.setdefault((case, name), []).append(result)
        print("CASE", turn, name, "|", case, json.dumps(result), "ROWS RIGHT" if ok else f"ROWS WRONG {rows} of {expected}, small {small}", flush=True)
        print(*("    " + l for l in first_save), sep="\n", flush=True)
        os.makedirs("whole", exist_ok=True)
        shutil.copy(WORK + "/log", f"whole/{turn}-{name}-{number}.log")
        process.kill()
        process.wait()
print("SUMMARY")
for key in dict.fromkeys(k for k, _ in found):
    for name in names:
        for r in found[key, name]:
            print(f"{key:28} {name:7} {r['per_s']:>7}/s  {r['slow']}  quiet {r.get('quiet_s')} s, longest {r.get('longest_quiet_s')} s  asked by {r.get('what_asked')}  99.9% {r['p999_us']}  longest {r['longest_us']} us  random wait {r['random_us']} us  longest hold {r['saves']['longest_hold_ms']} ms  held {r['saves']['held_ms']} ms  saves {r['saves']['saves']}  waits for a copy {r['copy_waits']}  log {r['log_mb']} MB  before the kill {r.get('before_the_kill')}  by hand {r.get('by_hand')}  shutdown {r.get('shutdown_s')} s  start {r['start_s']} s  missing {r['rows_missing']}  parts {r['saves']['parts_ms']}  replica equal after {r.get('replica_equal_after_s')}", flush=True)
print("END", flush=True)
