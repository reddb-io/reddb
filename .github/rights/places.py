"""places3.py CLIENT OLD FIRST NEW SLOW FAST: places for writes that wait for the disk (B-1193).

FIRST gives a freed place for writes to whoever comes next, NEW to the oldest write that waits.
Two questions: is a server with one core as before (OLD against NEW), and what does the queue do
when the places run out: 24 connections, 20 places, a disk that needs 10 ms to confirm a write.
OLD reserves one of 16 slots for short work and classifies prepared calls as bulk. Give it 32 handlers (15 + 16 available). 16 tables with 2,000 rows, one-row
statements, windows of 15 seconds. Loopback, made-up data."""
import json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT, OLD, FIRST_NEW, NEW, SLOW, FAST = (os.path.abspath(a) for a in sys.argv[1:7])
PROGRAMS = {"old": OLD, "first": FIRST_NEW, "new": NEW}
PORT, ROWS, WARM, TABLES, WINDOW = 16100, 2_000, 2, 16, 15
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
FIRST = [10_000_000]
WORDS = {"100,0": "UPDATE", "0,100": "INSERT", "50,0": "half reads"}


def http(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")


def log(work):
    return re.sub(r"\x1b\[[0-9;]*m", "", open(work + "/log", errors="replace").read())


def metric(name):
    return sum(float(l.split()[-1]) for l in http("/metrics").splitlines() if l.startswith(name))


def start(red, folder, cores, budget, handlers):
    work = folder + "/work"
    shutil.rmtree(work, True)
    os.makedirs(work)
    env = dict(ENV, RUST_LOG="info", **({"REDDB_MEMORY_BUDGET": str(budget)} if budget else {}))
    out = open(work + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", cores, red, "server", f"--path={work}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}", *(["--http-max-handlers", str(handlers)] if handlers else [])], env=env, stdout=out, stderr=out, cwd=work)
    for _ in range(600):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            break
        except OSError:
            time.sleep(.1)
    else:
        process.kill()
    if process.poll() is not None:
        raise SystemExit("does not start: " + log(work)[-1500:])
    for table in range(TABLES):
        ask(f"CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{table} (id, grp, amount, note) VALUES " + ",".join(
                f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)))
    http("/checkpoint", {})
    time.sleep(1)
    return process, work


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


def status(process, name):
    return next(int(l.split()[1]) for l in open(f"/proc/{process.pid}/status") if l.startswith(name))


def case(process, work, others, kind, connections):
    client = subprocess.Popen(["taskset", "-c", others, CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM), str(WINDOW),
                               str(ROWS), str(FIRST[0]), str(TABLES)], env=dict(ENV, FORM="prepared"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    FIRST[0] += 10_000_000

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + line + client.stdout.read()[:600] + log(work)[-1000:])
        return int(line)

    before, used = second(), cpu(process)
    counts = [second() for _ in range(WINDOW)]
    count = counts[-1] - before
    used, threads, memory = cpu(process) - used, status(process, "Threads"), status(process, "VmHWM") / 1024
    done = json.loads(client.stdout.readlines()[-1])
    if client.wait():
        raise SystemExit("the client failed")
    place = 2 if kind == "0,100" else 1
    return dict(per_s=round(count / WINDOW), p50_ms=done["p50_us"][place] / 1000, p99_ms=done["p99_us"][place] / 1000, longest_ms=done["longest_us"][place] / 1000,
                read_p99_ms=done["p99_us"][0] / 1000 if kind == "50,0" else 0, cpu_us=round(used / max(count, 1) * 1e6), threads=threads, memory_mb=round(memory))


# Folder, cores of the server, cores of the client, memory budget, turns, places and handlers of each program, cases.
GROUPS = [
    ("fast disk, 1 core, 512 MB", FAST, "0", "2,3", 512 << 20, 4, {"old": (16, 0), "new": (16, 0)}, [("100,0", 24)]),
    ("slow disk, 2 cores, places run out", SLOW, "0,1", "2,3", 0, 2, {"old": (16, 32), "first": (20, 20), "new": (20, 20)}, [("100,0", 24), ("50,0", 24)]),
]
found, began = {}, time.time()
for title, folder, cores, others, budget, turns, programs, cases in GROUPS:
    for turn in range(turns):
        for name in list(programs)[::-1 if turn % 2 else 1]:
            wanted, handlers = programs[name]
            process, work = start(PROGRAMS[name], folder, cores, budget, handlers)
            limit = metric("reddb_execution_active_limit ")
            if limit != wanted:
                raise SystemExit(f"{title} {name}: {limit} places, not {wanted}")
            for kind, connections in cases:
                result = case(process, work, others, kind, connections)
                found.setdefault((title, WORDS[kind], connections), {}).setdefault(name, []).append(result)
                print("CASE", turn, title, name, WORDS[kind], connections, json.dumps(result), flush=True)
            process.terminate()
            try:
                process.wait(60)
            except subprocess.TimeoutExpired:
                process.kill()
                print("DID NOT STOP", name)
print(f"SUMMARY, the mean of all turns; {time.time() - began:.0f} s in all")
bad = []
for (title, word, connections), runs in found.items():
    mean = {name: {k: statistics.mean(r[k] for r in all_) for k in all_[0]} for name, all_ in runs.items()}
    print(f"{title} | {word} | {connections} connections")
    for name, values in mean.items():
        print(f"    {name:5} " + ", ".join(f"{k} {v:.4g}" for k, v in values.items() if v), flush=True)
    for name, samples in runs.items():
        print("WORST", name, "ms", max(sample["longest_ms"] for sample in samples), flush=True)
    base, new = mean["first" if "first" in mean else "old"], mean["new"]
    if new["per_s"] < .95 * base["per_s"] or new["p99_ms"] > 1.15 * base["p99_ms"]:
        bad.append(f"{title}, {word}")
print("END", f"WORSE: {bad}" if bad else "one core is as before, and the queue is not worse")
