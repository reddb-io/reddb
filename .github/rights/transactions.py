"""transactions.py CLIENT OLD NEW SLOW FAST: COMMIT shares its wait for the disk (B-1203).

16 tables with 2,000 rows. BEGIN, one statement, COMMIT, and single UPDATEs to compare. OLD and
NEW after each other, then in the other order. Two cores for the server, on a disk that needs
10 ms to confirm a write and on the disk of the machine. At most 8 connections, windows of 12
seconds. Loopback, made-up data."""
import json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT, OLD, NEW, SLOW, FAST = (os.path.abspath(a) for a in sys.argv[1:6])
PORT, ROWS, WARM, TABLES, WINDOW = 16100, 2_000, 2, 16, 12
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
FIRST = [10_000_000]
WORDS = {"100,0": "UPDATE", "0,100": "INSERT"}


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


def start(red, folder, cores, budget):
    work = folder + "/work"
    shutil.rmtree(work, True)
    os.makedirs(work)
    env = dict(ENV, RUST_LOG="info", **({"REDDB_MEMORY_BUDGET": str(budget)} if budget else {}))
    out = open(work + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", cores, red, "server", f"--path={work}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=env, stdout=out, stderr=out, cwd=work)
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


def case(process, work, others, whole, kind, connections):
    client = subprocess.Popen(["taskset", "-c", others, CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM), str(WINDOW),
                               str(ROWS), str(FIRST[0]), str(TABLES)], env=dict(ENV, FORM="prepared", **({"TXN": "1"} if whole else {})), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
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


# Folder, cores of the server, cores of the client, memory budget, cases: with BEGIN and COMMIT or not.
GROUPS = [
    ("slow disk", SLOW, "0,1", "2,3", 0, [(True, "100,0", 1), (True, "100,0", 4), (True, "100,0", 8), (True, "0,100", 8), (False, "100,0", 8)]),
    ("fast disk", FAST, "0,1", "2,3", 0, [(True, "100,0", 1), (True, "100,0", 8), (True, "0,100", 8), (False, "100,0", 8)]),
]
found, began = {}, time.time()
for turn, order in enumerate((("old", "new"), ("new", "old"))):
    for title, folder, cores, others, budget, cases in GROUPS:
        for name in order:
            process, work = start(OLD if name == "old" else NEW, folder, cores, budget)
            for whole, kind, connections in cases:
                result = case(process, work, others, whole, kind, connections)
                word = ("transaction " if whole else "single ") + WORDS[kind]
                found.setdefault((title, word, connections), {}).setdefault(name, []).append(result)
                print("CASE", turn, title, name, word, connections, json.dumps(result), flush=True)
            process.terminate()
            try:
                process.wait(60)
            except subprocess.TimeoutExpired:
                process.kill()
                print("DID NOT STOP", name)
print(f"SUMMARY, old -> new, the middle of two turns; {time.time() - began:.0f} s in all")
slower = False
for (title, word, connections), both in found.items():
    pairs = [n["per_s"] / o["per_s"] for o, n in zip(both["old"], both["new"])]
    middle = {k: [statistics.mean(r[k] for r in both[name]) for name in ("old", "new")] for k in both["old"][0]}
    print(f"{title} | {word} | {connections} |", " ".join(f"{p:.2f}" for p in pairs), "|",
          ", ".join(f"{k} {a:.4g} -> {b:.4g}" for k, (a, b) in middle.items() if a or b), flush=True)
    slower |= statistics.mean(pairs) < .95
print("END", "SOMETHING IS MORE THAN 5% SLOWER" if slower else "nothing is more than 5% slower")
