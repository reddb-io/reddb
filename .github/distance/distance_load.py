"""distance_load.py CLIENT RED TURNS: loads of new rows with a longer way between two saves.

One program, REDDB_TRIAL_CHECKPOINT_ROWS = 16384 (as today), 65536, 131072. INSERTs of 500 rows from 8 and
48 connections into one table and into four, without and with a second index on a random value.
4 GB of memory for the server, 3 cores, a disk. Each window is a new server. At its end the server is
killed in the middle of the load: the time until it reads the first row again, and every confirmed row
must be there. In the last turn the load stops instead and a save is asked for: the time until the data
is saved, and the time for the columns of analytic queries after it. Made-up data, loopback."""
import json, os, re, shutil, signal, statistics, subprocess, sys, threading, time, urllib.request

CLIENT, RED, TURNS = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
PORT, WORK, SECONDS, EACH = 16100, os.path.abspath("work"), int(os.environ.get("WINDOW_S", "30")), 500
WAYS = [int(w) for w in os.environ.get("WAYS", "16384 65536 131072").split()]
CASES = [tuple(int(x) for x in c.split("/")) for c in os.environ.get("CASES", "8/1/0 8/1/1 8/4/0 8/4/1 48/1/0 48/1/1 48/4/0 48/4/1").split()]
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV.update(REDDB_MEMORY_BUDGET=str(4 << 30), RUST_LOG="info,reddb::checkpoint=debug")
COUNTERS = {"held_ms": "reddb_checkpoint_lock_hold_ms_total", "waited_ms": "reddb_checkpoint_volume_delta_headroom_wait_ms_total",
            "waits": "reddb_checkpoint_volume_delta_headroom_waits_total"}


def http(path, body=None, wait=600):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", data, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=wait) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def lines(name):
    return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(f"{WORK}/{name}", errors="replace")]


def start(way, name, first=False):
    log, began = open(f"{WORK}/{name}", "ab"), time.time()
    process = subprocess.Popen(
        ["taskset", "-c", "0-2", RED, "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-handler-timeout-ms=600000",
         "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"],
        env=dict(ENV, REDDB_TRIAL_CHECKPOINT_ROWS=str(way)), stdout=log, stderr=log, cwd=WORK)
    while time.time() - began < 600 and process.poll() is None:
        try:
            http("/health/live")
            if first or ask("SELECT id FROM t0 WHERE id = 1"):
                if not any(f"TRIAL checkpoint_mutations_max={way}" in l for l in lines(name)) and not first:
                    raise SystemExit("THE SETTING HAS NO EFFECT")
                return process, time.time() - began
            raise SystemExit("ROW 1 IS MISSING")
        except OSError:
            time.sleep(.03)
    raise SystemExit("does not start " + "".join(lines(name))[-1500:])


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


def written(process):
    return sum(int(l.split()[1]) for l in open(f"/proc/{process.pid}/io") if l.startswith("write_bytes")) / 1e6


def peak(process):
    return sum(int(l.split()[1]) for l in open(f"/proc/{process.pid}/status") if l.startswith("VmHWM")) / 1024


def counters():
    text = http("/metrics")
    return {k: sum(float(l.split()[-1]) for l in text.splitlines() if l.startswith(name + " ") or l.startswith(name + "{")) for k, name in COUNTERS.items()}


def log_mb():
    size = 0
    for d, _, files in os.walk(WORK):
        for f in files:
            if "wal" in f.lower() or "wal" in d.lower():
                try:
                    size += os.path.getsize(os.path.join(d, f))
                except OSError:
                    pass
    return size / 1e6


def one(turn, way, connections, tables, index):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    subprocess.run(["sync"], check=True)
    process, _ = start(way, "first.log", True)
    for n in range(tables):
        ask(f"CREATE TABLE t{n} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        if index:
            ask(f"CREATE INDEX i{n} ON t{n} (grp) USING BTREE")
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", str(connections), str(EACH), str(tables), str(SECONDS + 60)],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    told = []
    reader = threading.Thread(target=lambda: told.extend(client.stdout), daemon=True)
    reader.start()
    # The first five seconds hold the first save of a table: not in the numbers.
    points, most = [], 0
    for second in (5, 5 + SECONDS):
        while len(told) < 2 * second:
            if client.poll() is not None or process.poll() is not None:
                raise SystemExit(f"ended early: client {client.poll()} {client.stderr.read()[:600]} server {process.poll()} " + "".join(lines("first.log"))[-1200:])
            most = max(most, log_mb())
            time.sleep(.02)
        points.append((int(told[2 * second - 1]), cpu(process), written(process), counters()))
    memory, killed_log = peak(process), log_mb()
    save_s = columns_s = 0
    if turn == TURNS - 1:
        # The client ends here without its last line; what it confirmed is in `told`.
        client.kill()
        reader.join(60)
        time.sleep(1)
        http("/checkpoint", {})
        phases = {m[1]: int(m[2]) / 1000 for l in lines("first.log") if (m := re.search(r'phase="?(project_sql_tables|sql_tables_complete)"? elapsed_ms=(\d+)', l))}
        if len(phases) != 2:
            raise SystemExit("NO PHASES " + "".join(l for l in lines("first.log") if "checkpoint progress" in l)[-800:])
        save_s, columns_s = phases["project_sql_tables"], phases["sql_tables_complete"] - phases["project_sql_tables"]
        end = dict(rows=int(told[-1]), p50_ms=0, p99_ms=0, longest_ms=0)
    process.send_signal(signal.SIGKILL)
    process.wait()
    reader.join(60)
    if turn < TURNS - 1:
        end = json.loads(told[-1])
    first_log = lines("first.log")
    a, b = points
    saves = [l for l in first_log if "volume delta checkpoint completed" in l]
    holds = [int(m[1]) for l in saves if (m := re.search(r"lock_hold_ms_last=(\d+)", l))]
    process, took = start(way, "again.log")
    rows = sum(int(ask(f"SELECT COUNT(*) AS n FROM t{n}")[0]["n"]) for n in range(tables))
    right = end["rows"] <= rows and (turn == TURNS - 1 or rows <= end["rows"] + connections * EACH)
    result = dict(per_s=round((b[0] - a[0]) / SECONDS), cores=round((b[1] - a[1]) / SECONDS, 2), cpu_us=round((b[1] - a[1]) / max(1, b[0] - a[0]) * 1e6, 1),
                  bytes_per_row=round((b[2] - a[2]) * 1e6 / max(1, b[0] - a[0])), p50_ms=end["p50_ms"], p99_ms=end["p99_ms"], longest_ms=end["longest_ms"],
                  saves=len(saves), hold_ms=round(statistics.median(holds)) if holds else 0, longest_hold_ms=max(holds, default=0),
                  held=round((b[3]["held_ms"] - a[3]["held_ms"]) / SECONDS / 10, 1), waits=round(b[3]["waits"] - a[3]["waits"]),
                  waited=round((b[3]["waited_ms"] - a[3]["waited_ms"]) / SECONDS / 10 / connections, 1),
                  copied=sum("republishes a whole collection" in l and "collection=t" in l for l in first_log),
                  memory_mb=round(memory), log_mb=round(killed_log), most_log_mb=round(most), start_s=round(took, 2), save_s=round(save_s, 1), columns_s=round(columns_s, 1), rows_right=right)
    print("CASE", turn, way, f"{connections}/{tables}/{index}", json.dumps(result), flush=True)
    os.makedirs("whole", exist_ok=True)
    for f in ("first", "again"):
        shutil.copy(f"{WORK}/{f}.log", f"whole/{turn}-{way}-{connections}-{tables}-{index}-{f}.log")
    process.kill()
    process.wait()
    return result


found = {}
for turn in range(TURNS):
    for case in CASES:
        for way in WAYS if turn % 2 == 0 else WAYS[::-1]:
            found.setdefault((case, way), []).append(one(turn, way, *case))
print("SUMMARY, medians of the turns; case = connections/tables/second index")
keys = ["per_s", "cores", "cpu_us", "bytes_per_row", "p50_ms", "p99_ms", "longest_ms", "saves", "hold_ms", "longest_hold_ms", "held", "waited", "copied", "memory_mb", "log_mb", "start_s", "save_s", "columns_s"]
print("case way " + " ".join(keys) + " faster")
for case in CASES:
    base = found[case, WAYS[0]]
    for way in WAYS:
        mine = found[case, way]
        faster = " ".join(f"{m['per_s'] / b['per_s']:.2f}" for m, b in zip(mine, base))
        # The last turn has no kill in a load and no times of single statements; only it has the save.
        of = lambda k: mine[-1:] if k in ("save_s", "columns_s") else mine[:-1] or mine if k in ("p50_ms", "p99_ms", "longest_ms", "log_mb", "start_s") else mine
        print("/".join(map(str, case)), way, " ".join(str(round(statistics.median(x[k] for x in of(k)), 2)) for k in keys), "|", faster, flush=True)
print("END", flush=True)
sys.exit(0 if all(x["rows_right"] for r in found.values() for x in r) else 1)
