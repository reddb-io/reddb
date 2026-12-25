"""beside.py CLIENT RED: does one reader of a range slow 47 writers of single rows down, and where do they wait (B-1027)?
200,000 rows in one table, 3 cores, UPDATEs by key. Loopback, made-up data."""
import collections, http.client, json, os, re, secrets, shutil, statistics, subprocess, sys, threading, time, urllib.request

CLIENT, RED = map(os.path.abspath, sys.argv[1:3])
PORT, ROWS, WORK, PERF = 16100, 200_000, os.environ.get("WORKDIR") or os.path.abspath("work"), os.environ["PERF"]
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}


def http_(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http_("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def start():
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", RED, "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    for _ in range(400):
        try:
            http_("/health/live")
            break
        except OSError:
            time.sleep(.1)
    for table in ("t0", "other"):
        ask(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO {table} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)))
        ask(f"CREATE INDEX {table}_grp ON {table} (grp) USING BTREE")
    http_("/checkpoint", {})
    time.sleep(2)
    return process


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


def trial():
    lines = [l for l in open(WORK + "/log", errors="replace") if l.startswith("TRIAL ")]
    return {k: tuple(map(int, v.split("/"))) for k, v in (w.split("=") for w in lines[-1].split()[1:])} if lines else {}


def reader(kind, pause, stop, times):
    link, k = http.client.HTTPConnection("127.0.0.1", PORT, timeout=100), 0
    while not stop.is_set():
        k += 7919
        low = k % (ROWS - 200) + 1
        table, filter_ = ("other" if kind == "other table" else "t0"), f"grp BETWEEN {low} AND {low + 99}"
        if kind == "by key":
            filter_ = f"id = {low}"
        began = time.time()
        link.request("POST", "/query", json.dumps({"query": f"SELECT id, amount FROM {table} WHERE {filter_}"}), {"content-type": "application/json"})
        found = json.loads(link.getresponse().read())
        times.append(time.time() - began)
        if len(found["result"]["records"]) != (1 if kind == "by key" else 100):
            raise SystemExit(f"WRONG {str(found)[:300]}")
        time.sleep(pause)


def short(name):
    name = re.sub(r"\+0x[0-9a-f]+$", "", name)
    name = re.sub(r"::h[0-9a-f]{16}$", "", name)
    for _ in range(4):
        name = re.sub(r"<[^<>]*>", "", name)
    return "::".join(name.split("::")[-2:])


def stacks(path, title):
    text = subprocess.run(["sudo", PERF, "script", "--no-inline", "-i", path, "-F", "comm,ip,sym"], capture_output=True, text=True, errors="replace").stdout
    found = collections.Counter()
    for block in text.split("\n\n"):
        names = [short(l.strip().split(" ", 1)[1]) for l in block.split("\n")[1:] if " " in l.strip()]
        ours = [n for n in names if "::" in n and not re.search(r"^(parking_lot|parking_lot_core|std|core|sys|futex|condvar|raw_|thread_parker|word_lock)|call_once|catch_unwind", n)]
        found[" < ".join(ours[:9]) or " < ".join(names[-3:])] += 1
    total = sum(found.values())
    print(f"  {title}: {total} samples", flush=True)
    for name, count in found.most_common(22):
        print(f"    {100 * count / max(total, 1):5.1f}% {name[:420]}", flush=True)


def case(process, title, kind=None, pause=0.0, record=None, seconds=10):
    stop, times, threads = threading.Event(), [], []
    if kind:
        threads = [threading.Thread(target=reader, args=(kind, pause, stop, times))]
        [t.start() for t in threads]
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", "100,0", "47", "3", str(seconds + 1), str(ROWS), str(ROWS + 1), "1"],
                              env=dict(ENV, TOKEN="", FORM="$1"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    marks = []
    for turn in range(seconds + 1):
        marks.append((int(client.stdout.readline()), cpu(process), trial(), len(times)))
        if turn == 1 and record:
            what = ["-e", "sched:sched_switch", "--call-graph", "fp"] if record == "waits" else ["-e", "cpu-clock", "-F", "999", "--call-graph", "fp"]
            subprocess.run(["sudo", PERF, "record", "-q", *what, "-m", "16M", "-p", str(process.pid), "-o", WORK + "/p.data", "--", "sleep", "3"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    done = json.loads([l for l in client.stdout][-1])
    client.wait()
    stop.set()
    [t.join() for t in threads]
    a, b = marks[0], marks[-1]
    writes, cores, reads = (b[0] - a[0]) / seconds, (b[1] - a[1]) / seconds, (b[3] - a[3]) / seconds
    line = f"CASE {title}: {writes:.0f} writes/s, {cores:.2f} cores, {cores / max(writes, 1) * 1e6:.0f} us each, 99% {done['p99_us']} us; reader {reads:.0f}/s"
    if times:
        line += f", middle {statistics.median(times) * 1000:.2f} ms"
    print(line, flush=True)
    print("     seconds", [y[0] - x[0] for x, y in zip(marks, marks[1:])], flush=True)
    if a[2] and b[2] and kind:
        for name in b[2]:
            count, amount = (y - x for x, y in zip(a[2].get(name, (0, 0)), b[2][name]))
            if count:
                print(f"     {name}: {count / seconds:.0f}/s, {amount / count:.0f} {'rows' if name in ('found', 'listed') else 'us'} each, "
                      f"{amount / seconds / 1000:.0f} per 1,000", flush=True)
    if record:
        stacks(WORK + "/p.data", record)


process = start()
for turn in range(2):
    case(process, "writers alone")
    case(process, "with ranges of the same table", "range")
    case(process, "with ranges, 10 a second", "range", .1)
    case(process, "with ranges, 50 a second", "range", .017)
    case(process, "with ranges of another table", "other table")
    case(process, "with reads by key", "by key")
case(process, "writers alone, where they wait", record="waits")
case(process, "with ranges, where they wait", "range", record="waits")
case(process, "writers alone, where they calculate", record="cpu")
case(process, "with ranges, where they calculate", "range", record="cpu")
process.kill()
process.wait()
print("LOG", *[re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:240] for l in open(WORK + "/log", errors="replace") if " WARN " in l or "held writers" in l][-12:], sep="\n  ")
print("END", flush=True)
