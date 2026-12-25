"""replog.py CLIENT name=RED ...: one-row statements on a primary with one connected replica.

For each program a new primary (2 cores), a new replica (1 core) and a client with 48 connections (1 core): 60 s of
INSERTs, of UPDATEs by key, and of a mix (30% UPDATE, 20% INSERT, 50% reads by key), rows of about 100 bytes in 16 tables. At the end the replica must have the same
rows. The size of the replication log is read five times a second; a cleanup is where it gets smaller.
Loopback, made-up data."""
import datetime, json, os, re, secrets, shutil, statistics, subprocess, sys, threading, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[2:]]
PORT, ROWS, TABLES, WARM, SECONDS, MIX_SECONDS = 16300, 5_000, 16, 3, int(os.environ.get("SECONDS_EACH", "60")), int(os.environ.get("MIX_SECONDS", "110"))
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


def report(lines, shorter):
    """Everything that happened, by the clock: stops of the clients, cleanups of the log, saves of the server."""
    events = []
    for line in lines:
        if line.startswith("STOP "):
            at, count, longest, reads, updates, inserts = map(int, line.split()[1:])
            if longest >= 30:
                events.append((at, f"CLIENTS {count} waited, longest {longest} ms ({reads} reads, {updates} UPDATEs, {inserts} INSERTs)"))
    for at, a, b in shorter:
        events.append((at, f"CLEANUP {a / 1e6:.1f} -> {b / 1e6:.1f} MB"))
    began = min([at for at, _ in events], default=0) - 5000
    for line in open(f"{WORK}/primary.log", errors="replace"):
        line = re.sub(r"\x1b\[[0-9;]*m", "", line).strip()
        if "checkpoint" in line and re.match(r"\d{4}-", line):
            at = datetime.datetime.fromisoformat(line[:26].rstrip("Z") + "+00:00").timestamp() * 1000
            if at >= began:
                events.append((at, "SERVER " + line[28:900]))
    events.sort()
    for at, what in events[:120]:
        print("  EVENT", datetime.datetime.fromtimestamp(at / 1000, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3], what, flush=True)


# changes, inserts; the rest are reads by key.
STEPS = (("INSERT", "0,100"), ("UPDATE", "100,0"), ("MIXED", "30,20"))
for turn, (name, red) in enumerate(PROGRAMS):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    print("PROGRAM", turn, name, flush=True)
    primary = start(red, "primary", PORT, "0,1", ["--role", "primary"])
    replica = start(red, "replica", PORT + 10, "2", ["--role", "replica", "--primary-addr", f"http://127.0.0.1:{PORT + 1}"])
    for table in range(TABLES):
        ask(f"CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{table} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{secrets.token_hex(38)}')" for i in range(first, first + 500)))
    equal("before")
    http("/checkpoint", {})
    time.sleep(2)
    first = ROWS + 1
    for step, load in STEPS:
        sizes, going, shorter = [log_size()], threading.Event(), []
        seconds = MIX_SECONDS if step == "MIXED" else SECONDS

        def watch():
            while not going.wait(.01):
                sizes.append(log_size())
                if sizes[-1] < sizes[-2]:
                    shorter.append((time.time() * 1000, sizes[-2], sizes[-1]))

        watcher = threading.Thread(target=watch)
        watcher.start()
        before, bytes_before = (cpu(primary), cpu(replica)), written(primary)
        done = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds), str(ROWS), str(first), str(TABLES)],
                              env=dict(ENV, FORM="$1"), capture_output=True, text=True)
        used = [round(b - a, 1) for a, b in zip(before, (cpu(primary), cpu(replica)))]
        bytes_used = [b - a for a, b in zip(bytes_before, written(primary))]
        going.set()
        watcher.join()
        lines = done.stdout.split("\n")
        counts = [int(l) for l in lines if l.strip().isdigit()]
        if done.returncode or len(counts) < seconds:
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
        report(lines, shorter)
        first += last["all"]
        equal("after " + step)
    text = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:300] for who in ("primary", "replica") for l in open(f"{WORK}/{who}.log", errors="replace") if " WARN" in l or " ERROR" in l]
    print("LOG", len(text), *text[-8:], sep="\n  ", flush=True)
    for process in (replica, primary):
        process.kill()
        process.wait()
print("END", flush=True)
for step, _ in STEPS:
    for what in ("per_s", "worst_5s", "cpu_us", "written", "to_disk", "p99_ms", "p999_ms", "longest_ms", "cleanups", "log_mb_most"):
        by = {name: [f[what] for n, s, f in RESULTS if n == name and s == step] for name, _ in PROGRAMS}
        print("TOTAL", step, what, "  ".join(f"{n}: {sum(v) / len(v):.1f} {v}" for n, v in by.items()), flush=True)
        if {"old", "new"} <= set(by) and all(by["old"]):
            pairs = [100 * (b / a - 1) for a, b in zip(by["old"], by["new"])]
            print("  new against old, pair by pair:", " ".join(f"{x:+.1f}%" for x in pairs), f"median {statistics.median(pairs):+.1f}%",
                  f"mean {100 * (sum(by['new']) / sum(by['old']) - 1):+.1f}%", flush=True)
