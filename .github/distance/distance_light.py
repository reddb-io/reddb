"""distance_light.py CLIENT RED: a longer way between two saves, light form (B-1197).

One program, REDDB_TRIAL_CHECKPOINT_ROWS = 16384 (as today), 65536, 131072. One million new rows, INSERTs
of 500 rows from 8 connections, into one table and into four, three turns each. After a load a save is
asked for: the time until the data is saved, and the time for the columns of analytic queries after it.
In the first turn with one table the server is killed after the load instead: the time until it reads
the first row again. Every row must be there. 3 cores and 4 GB for the server, a new server for each
load, about 10 minutes in all. Made-up data, loopback."""
import json, os, re, shutil, signal, statistics, subprocess, sys, time, urllib.request

CLIENT, RED, TURNS = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), 3
PORT, WORK, EACH, CONNECTIONS = 16100, os.path.abspath("work"), 500, 8
ROWS = int(os.environ.get("ROWS", "1000000"))
WAYS = [int(w) for w in os.environ.get("WAYS", "16384 65536 131072").split()]
TABLES = [int(n) for n in os.environ.get("TABLES", "1 4").split()]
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


def one(turn, way, tables):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    subprocess.run(["sync"], check=True)
    process, _ = start(way, "first.log", True)
    for n in range(tables):
        ask(f"CREATE TABLE t{n} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    a = cpu(process), written(process), counters()
    done = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", str(CONNECTIONS), str(EACH), str(tables), str(ROWS)],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=300)
    if done.returncode:
        raise SystemExit(f"THE LOAD FAILED {done.stderr[:800]} " + "".join(lines("first.log"))[-1200:])
    end = json.loads(done.stdout)
    b, memory = (cpu(process), written(process), counters()), peak(process)
    if not any(f"TRIAL checkpoint_mutations_max={way}" in l for l in lines("first.log")):
        raise SystemExit("THE SETTING HAS NO EFFECT")
    saves = [l for l in lines("first.log") if "volume delta checkpoint completed" in l]
    result = dict(per_s=end["per_s"], seconds=end["seconds"], p50_ms=end["p50_ms"], p99_ms=end["p99_ms"], longest_ms=end["longest_ms"],
                  cpu_us=round((b[0] - a[0]) / ROWS * 1e6, 1), bytes_per_row=round((b[1] - a[1]) * 1e6 / ROWS), saves=len(saves),
                  held=round((b[2]["held_ms"] - a[2]["held_ms"]) / end["seconds"] / 10, 1),
                  waited=round((b[2]["waited_ms"] - a[2]["waited_ms"]) / end["seconds"] / 10 / CONNECTIONS, 1), memory_mb=round(memory))
    for name in ("lock_hold", "collections", "publication", "wal_truncation"):
        times = [int(m[1]) for l in saves if (m := re.search(name + r"_ms_last=(\d+)", l))]
        result[name] = [round(statistics.median(times)), max(times)] if times else []
    if turn == 0 and tables == 1:
        process.send_signal(signal.SIGKILL)
        process.wait()
        process, took = start(way, "again.log")
        result["start_s"] = round(took, 2)
    else:
        http("/checkpoint", {})
        phases = {m[1]: int(m[2]) / 1000 for l in lines("first.log") if (m := re.search(r'phase="?(project_sql_tables|sql_tables_complete)"? elapsed_ms=(\d+)', l))}
        if len(phases) != 2:
            raise SystemExit("NO PHASES " + "".join(l for l in lines("first.log") if "checkpoint progress" in l)[-800:])
        result["save_s"] = round(phases["project_sql_tables"], 2)
        result["columns_s"] = round(phases["sql_tables_complete"] - phases["project_sql_tables"], 2)
    result["rows_right"] = end["rows"] == ROWS == sum(int(ask(f"SELECT COUNT(*) AS n FROM t{n}")[0]["n"]) for n in range(tables))
    print("CASE", turn, way, tables, json.dumps(result), flush=True)
    os.makedirs("whole", exist_ok=True)
    shutil.copy(f"{WORK}/first.log", f"whole/{turn}-{way}-{tables}.log")
    process.kill()
    process.wait()
    return result


found = {}
for turn in range(TURNS):
    for tables in TABLES:
        for way in WAYS if turn % 2 == 0 else WAYS[::-1]:
            found.setdefault((tables, way), []).append(one(turn, way, tables))
print("SUMMARY, medians of the turns, `longest_ms` the longest of all; `faster` for each turn")
keys = ["per_s", "p50_ms", "p99_ms", "cpu_us", "bytes_per_row", "saves", "held", "waited", "memory_mb", "start_s", "save_s", "columns_s"]
print("tables way longest_ms " + " ".join(keys) + " | faster")
for tables, way in sorted(found):
    mine = found[tables, way]
    middle = lambda k: round(statistics.median([x[k] for x in mine if k in x] or [0]), 2)
    faster = " ".join(f"{m['per_s'] / b['per_s']:.2f}" for m, b in zip(mine, found[tables, WAYS[0]]))
    print(tables, way, max(x["longest_ms"] for x in mine), *(middle(k) for k in keys), "|", faster, flush=True)
print("END", flush=True)
sys.exit(0 if all(x["rows_right"] for r in found.values() for x in r) else 1)
