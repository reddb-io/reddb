"""replog.py CLIENT name=RED ...: one-row statements on a primary with one connected replica.

For each program a new primary (2 cores), a new replica (1 core) and a client with 48 connections (1 core): 60 s of
INSERTs, of UPDATEs by key, and of a mix (30% UPDATE, 20% INSERT, 50% reads by key), rows of about 100 bytes in 16 tables. At the end the replica must have the same
rows. The size of the replication log is read a hundred times a second; a cleanup is where it gets smaller.
Every step ends after a fixed number of changed rows. The tables are saved when each has about 100,000 row versions,
in the middle of the mix. PAIRS pairs: in the first half a cleanup is due about a second after that save begins, in the
second half it is far from it. For that a side table takes a few rows of 64 KB before the start, on both programs alike.
Loopback, made-up data."""
import datetime, json, os, re, secrets, shutil, statistics, subprocess, sys, threading, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
RED = dict(a.split("=", 1) for a in sys.argv[2:])
PORT, ROWS, TABLES, WARM, SECONDS, MIX_SECONDS = 16300, 5_000, 16, 3, int(os.environ.get("SECONDS_EACH", "60")), int(os.environ.get("MIX_SECONDS", "110"))
CHANGES = {"INSERT": 540_000, "UPDATE": 510_000, "MIXED": 570_000}
PAIRS, CYCLE_MB, KEPT = int(os.environ.get("PAIRS", "8")), 66, os.path.abspath("kept")
WORK = os.path.abspath(os.environ.get("WORK", "work-log"))
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def http(path, body=None, port=PORT):
    request = urllib.request.Request(f"http://127.0.0.1:{port}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql, port=PORT):
    found = http("/query", {"query": sql}, port)
    if not found.get("ok", True):
        raise RuntimeError(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def start(red, name, port, cores, more):
    os.makedirs(f"{WORK}/{name}")
    log = open(f"{WORK}/{name}.log", "ab")
    process = subprocess.Popen(["taskset", "-c", cores, os.path.abspath(red), "server", f"--path={WORK}/{name}/a.rdb", "--no-auth", *more,
                                "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port + 1}",
                                "--wire-bind", f"127.0.0.1:{port + 2}"], env=ENV, stdout=log, stderr=log, cwd=f"{WORK}/{name}")
    for _ in range(600):
        if process.poll() is not None:
            break
        try:
            ask("SELECT 1 AS n", port)
            return process
        except (OSError, RuntimeError):
            time.sleep(.1)
    raise SystemExit(f"{name} does not start " + open(f"{WORK}/{name}.log", errors="replace").read()[-2500:])


def contents(port):
    return [tuple(int(ask(f"SELECT {what} AS n FROM t{table}", port)[0]["n"]) for what in ("COUNT(*)", "SUM(amount)", "SUM(id)")) for table in range(TABLES)]


def log_size():
    try:
        return os.path.getsize(f"{WORK}/primary/a.rdb.logical.wal")
    except OSError:
        return 0


def equal(title):
    """Waits until the replica has everything."""
    want, began, last = contents(PORT), time.time(), None
    while time.time() - began < 180:
        try:
            last = contents(PORT + 10)
            if last == want:
                print(f"  REPLICA {title}: the same rows after {time.time() - began:.1f} s", flush=True)
                return
        except (OSError, RuntimeError, KeyError, TypeError) as error:
            last = str(error)[:200]
        time.sleep(.5)
    print(f"  REPLICA {title}: DIFFERENT after 180 s", want[:3], last[:200 if isinstance(last, str) else 3], flush=True)


def written(process):
    """Bytes given to the disk, also when the disk is memory."""
    fields = dict(line.split(": ") for line in open(f"/proc/{process.pid}/io").read().splitlines())
    return int(fields["wchar"]), int(fields["write_bytes"])


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


RESULTS = []


def report(lines, shorter, trace, title):
    """Everything that happened, by the clock: stops of the clients, cleanups of the log, saves of the server."""
    events = []
    for line in lines:
        if line.startswith("STOP "):
            at, count, longest, reads, updates, inserts = map(int, line.split()[1:])
            if longest >= 30:
                events.append((at, f"CLIENTS {count} waited, longest {longest} ms ({reads} reads, {updates} UPDATEs, {inserts} INSERTs)"))
    for at, a, b in shorter:
        events.append((at, f"CLEANUP {a / 1e6:.1f} -> {b / 1e6:.1f} MB"))
    began, save = trace[0][0], None
    for line in open(f"{WORK}/primary.log", errors="replace"):
        line = re.sub(r"\x1b\[[0-9;]*m", "", line).strip()
        if "checkpoint" in line and re.match(r"\d{4}-", line):
            at = datetime.datetime.fromisoformat(line[:26].rstrip("Z") + "+00:00").timestamp() * 1000
            if at >= began:
                events.append((at, "SERVER " + line[28:900]))
                took = re.search(r"elapsed_ms=(\d+)", line)
                if took and int(took[1]) >= 100:
                    a, b = save or (at, at)
                    save = (min(a, at - int(took[1])), max(b, at))
    if save:
        inside = [e for e in events if save[0] - 100 <= e[0] <= save[1] + 300]
        size = next((s for at, s in trace if at >= save[0]), 0) / 1e6
        waits = [int(re.search(r"longest (\d+)", what)[1]) for _, what in inside if what.startswith("CLIENTS")]
        found = dict(ms=round(save[1] - save[0]), log_mb_at_start=round(size, 1), cleanups_inside=sum(what.startswith("CLEANUP") for _, what in inside),
                     longest_wait_ms=max(waits, default=0), stops=len(waits), waits_added_ms=sum(waits))
        print("SAVE", title, json.dumps(found), flush=True)
    events.sort()
    for at, what in events[:120]:
        print("  EVENT", datetime.datetime.fromtimestamp(at / 1000, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3], what, flush=True)
    return save and found


# changes, inserts; the rest are reads by key.
STEPS = (("INSERT", "0,100"), ("UPDATE", "100,0"), ("MIXED", "30,20"))
# The pilot says how long the log is when the save begins without the side table.
PROGRAMS = [("pilot", RED["new"], "")]
for pair in range(PAIRS):
    order = ("old", "new") if pair % 2 == 0 else ("new", "old")
    PROGRAMS += [(name, RED[name], "inside" if pair < PAIRS // 2 else "outside") for name in order]
at_start, SAVES = None, []
os.makedirs(KEPT)
for turn, (name, red, place) in enumerate(PROGRAMS):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    # A cleanup comes at about 67.5 MB, so the save has to begin at 65.5, or at half of that.
    pad_mb = 0 if name == "pilot" else ((65.5 if place == "inside" else 32.0) - at_start) % CYCLE_MB
    print("PROGRAM", turn, name, place, f"{pad_mb:.1f} MB in the side table", flush=True)
    primary = start(red, "primary", PORT, "0,1", ["--role", "primary"])
    replica = start(red, "replica", PORT + 10, "2", ["--role", "replica", "--primary-addr", f"http://127.0.0.1:{PORT + 1}"])
    for table in range(TABLES):
        ask(f"CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{table} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{secrets.token_hex(38)}')" for i in range(first, first + 500)))
    ask("CREATE TABLE side (id INTEGER PRIMARY KEY, note TEXT NOT NULL)")
    grown, rows = 0, 0
    while grown < pad_mb * 1e6 and rows < 4_000:
        size = log_size()
        ask(f"INSERT INTO side (id, note) VALUES ({rows}, '{secrets.token_hex(32_768)}')")
        grown, rows = grown + max(0, log_size() - size), rows + 1
    print(f"  {rows} rows in the side table, the log grew by {grown / 1e6:.1f} MB", flush=True)
    equal("before")
    http("/checkpoint", {})
    time.sleep(2)
    first = ROWS + 1
    for step, load in STEPS:
        sizes, going, shorter, trace = [log_size()], threading.Event(), [], [(time.time() * 1000, log_size())]
        seconds = MIX_SECONDS if step == "MIXED" else SECONDS

        def watch():
            while not going.wait(.01):
                sizes.append(log_size())
                trace.append((time.time() * 1000, sizes[-1]))
                if sizes[-1] < sizes[-2]:
                    shorter.append((time.time() * 1000, sizes[-2], sizes[-1]))

        watcher = threading.Thread(target=watch)
        watcher.start()
        before, bytes_before = (cpu(primary), cpu(replica)), written(primary)
        done = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds * 4), str(ROWS), str(first), str(TABLES)],
                              env=dict(ENV, FORM="$1", CHANGES=str(CHANGES[step])), capture_output=True, text=True)
        used = [round(b - a, 1) for a, b in zip(before, (cpu(primary), cpu(replica)))]
        bytes_used = [b - a for a, b in zip(bytes_before, written(primary))]
        going.set()
        watcher.join()
        lines = done.stdout.split("\n")
        counts = [int(l) for l in lines if l.strip().isdigit()]
        if done.returncode or len(counts) < 20:
            raise SystemExit("the client failed " + (done.stdout + done.stderr)[-800:] + open(f"{WORK}/primary.log", errors="replace").read()[-1500:])
        steps = [b - a for a, b in zip(counts, counts[1:])]
        last = json.loads([l for l in lines if l.startswith("{")][-1])
        kind = 2 if step == "INSERT" else 1
        RESULTS.append((name, step, result := dict(
            per_s=sum(steps) // len(steps), worst_second=min(steps), worst_5s=min(sum(steps[i:i + 5]) for i in range(len(steps) - 4)) // 5,
            p99_ms=last["p99_us"][kind] / 1000, p999_ms=last["p999_us"][kind] / 1000, longest_ms=round(last["longest_us"][kind] / 1000),
            all_kinds={what: last[what + "_us"] for what in ("p50", "p99", "p999", "longest")}, cpu_s=used, cpu_us=round(used[0] * 1e6 / last["all"]), written=round(bytes_used[0] / last["all"]), to_disk=round(bytes_used[1] / last["all"]),
            cleanups=sum(b < a for a, b in zip(sizes, sizes[1:])), log_mb_most=round(max(sizes) / 1e6, 1), log_mb_end=round(sizes[-1] / 1e6, 1))))
        print("CASE", turn, name, step, json.dumps(result), flush=True)
        print("SECONDS", steps, flush=True)
        save = report(lines, shorter, trace, f"{turn} {name} {step} {place}")
        open(f"{KEPT}/{turn}-{name}-{step}.txt", "w").write(done.stdout + "".join(f"\nSIZE {at:.0f} {size}" for at, size in trace[::5]))
        if step == "MIXED":
            if not save:
                raise SystemExit("no save in the mix")
            SAVES.append((name, place, save))
            at_start = at_start if at_start is not None else save["log_mb_at_start"]
        first += last["all"]
        equal("after " + step)
    text = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:300] for who in ("primary", "replica") for l in open(f"{WORK}/{who}.log", errors="replace") if " WARN" in l or " ERROR" in l]
    print("LOG", len(text), *text[-8:], sep="\n  ", flush=True)
    for process in (replica, primary):
        process.kill()
        process.wait()
    for who in ("primary", "replica"):
        shutil.copy(f"{WORK}/{who}.log", f"{KEPT}/{turn}-{name}-{who}.log")
print("END", flush=True)
for place in ("inside", "outside"):
    for what in ("ms", "cleanups_inside", "longest_wait_ms", "stops", "waits_added_ms"):
        print("SAVES", place, what, "  ".join(f"{n}: {[s[what] for name, p, s in SAVES if name == n and p == place]}" for n in ("old", "new")), flush=True)
for step, _ in STEPS:
    for what in ("per_s", "worst_5s", "cpu_us", "written", "to_disk", "p99_ms", "p999_ms", "longest_ms", "cleanups", "log_mb_most"):
        by = {name: [f[what] for n, s, f in RESULTS if n == name and s == step] for name in ("old", "new")}
        print("TOTAL", step, what, "  ".join(f"{n}: {sum(v) / len(v):.1f} {v}" for n, v in by.items()), flush=True)
        if {"old", "new"} <= set(by) and all(by["old"]):
            pairs = [100 * (b / a - 1) for a, b in zip(by["old"], by["new"])]
            print("  new against old, pair by pair:", " ".join(f"{x:+.1f}%" for x in pairs), f"median {statistics.median(pairs):+.1f}%",
                  f"mean {100 * (sum(by['new']) / sum(by['old']) - 1):+.1f}%", flush=True)
