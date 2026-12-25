"""start_kill.py CLIENT name=RED ...: how long a server needs to start after a kill, by the size of the log at the kill.

16 tables of 12,500 rows, one-row INSERTs, 48 connections, made-up data, 3 cores for the server.
Two kills for each program and turn, each in the middle of the load:
  equal    at the first moment after 60 s when the log has EQUAL_MB
  fullest  after 150 s, when the log has 95% of the most it had until then"""
import json, os, re, secrets, shutil, signal, statistics, subprocess, sys, threading, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[2:]]
PORT, WORK, TABLES, ROWS = 16100, os.path.abspath("work"), 16, 12_500
EQUAL_MB = float(os.environ.get("EQUAL_MB", "500"))
TURNS = int(os.environ.get("TURNS", "3"))
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug"
NOTE = secrets.token_hex(100)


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


def start(red, name):
    """The process, the seconds until it answers, and until the first row is read."""
    log, began, live = open(f"{WORK}/{name}", "ab"), time.time(), None
    process = subprocess.Popen(
        ["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth",
         "--http-handler-timeout-ms=600000", "--http-bind", f"127.0.0.1:{PORT}",
         "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"],
        env=ENV, stdout=log, stderr=log, cwd=WORK)
    while time.time() - began < 600 and process.poll() is None:
        try:
            http("/health/live")
            live = live or time.time() - began
            if name == "first.log":
                return process, live, live
            if ask("SELECT id FROM t0 WHERE id = 1"):
                return process, live, time.time() - began
            raise SystemExit("ROW 1 IS MISSING")
        except OSError:
            time.sleep(.05)
    raise SystemExit("does not start " + "".join(lines(name))[-1500:])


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


def one(turn, name, red, way):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    process, _, _ = start(red, "first.log")
    for n in range(TABLES):
        ask(f"CREATE TABLE t{n} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            values = ",".join(f"({i}, {i % 100}, 0, '{i:010}{NOTE[10:]}')" for i in range(first, first + 500))
            ask(f"INSERT INTO t{n} (id, grp, amount, note) VALUES {values}")
    http("/checkpoint", {})
    confirmed = []
    load = subprocess.Popen(
        ["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", "0,100", "48", "2", "400", str(ROWS), str(ROWS + 1), str(TABLES)],
        env=dict(ENV, TOKEN="", FORM="$1", TENTHS=os.path.abspath("tenths.txt")),
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    reader = threading.Thread(target=lambda: confirmed.extend(int(l) for l in load.stdout if l.strip().isdigit()), daemon=True)
    reader.start()
    began, most, reached = time.time(), 0, False
    while time.time() - began < 390:
        now, size = time.time() - began, log_mb()
        reached = now > 60 and size >= EQUAL_MB if way == "equal" else now > 150 and size >= .95 * most
        if reached:
            break
        if load.poll() is not None or process.poll() is not None:
            raise SystemExit(f"the load ended before the kill: client {load.poll()}, server {process.poll()}")
        most = max(most, size)
        time.sleep(.02)
    process.send_signal(signal.SIGKILL)
    process.wait()
    after, killed_at = log_mb(), time.time() - began
    load.kill()
    load.wait()
    reader.join()
    file_mb = os.path.getsize(WORK + "/a.rdb") / 1e6
    process, live, row = start(red, "again.log")
    counted = time.time()
    rows = sum(int(ask(f"SELECT COUNT(*) AS n FROM t{n}")[0]["n"]) for n in range(TABLES))
    counted = time.time() - counted
    # A job of the server may take a save soon after the start.
    time.sleep(10)
    told = lines("again.log")
    # The client prints what is confirmed once a second: at least so many rows.
    least = TABLES * ROWS + (confirmed[-1] if confirmed else 0)
    holds = [int(m[1]) for l in told if (m := re.search(r"checkpoint held writers.*?held_ms=(\d+)", l))]
    result = dict(
        reached=reached, killed_at_s=round(killed_at), log_mb=round(after), most_log_mb=round(max(most, after)), file_mb=round(file_mb),
        per_s=round((confirmed[-1] - confirmed[0]) / max(1, len(confirmed) - 1)) if confirmed else 0,
        live_s=round(live, 2), first_row_s=round(row, 2), counts_s=round(counted, 1),
        saves_in_replay=sum("mid-replay" in l for l in told),
        copied_tables=sum("republishes a whole collection" in l for l in told),
        copied_by_statement=sum("republishes a whole collection" in l and "query{" in l for l in told),
        longest_hold_ms=max(holds, default=0), rows_right=bool(confirmed) and rows >= least)
    print("CASE", turn, name, way, json.dumps(result), flush=True)
    os.makedirs("whole", exist_ok=True)
    shutil.copy(WORK + "/again.log", f"whole/{turn}-{name}-{way}-again.log")
    process.kill()
    process.wait()
    return result


found = {}
for turn in range(TURNS):
    for name, red in PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]:
        for way in ("equal", "fullest"):
            found.setdefault((way, name), []).append(one(turn, name, red, way))
print("SUMMARY")
for way in ("equal", "fullest"):
    for name, _ in PROGRAMS:
        r = found[way, name]
        show = lambda key: " / ".join(str(x[key]) for x in r)
        each = " / ".join(str(round(1000 * x["first_row_s"] / max(1, x["log_mb"]), 1)) for x in r)
        print(f"{way:8}{name:14} first row {show('first_row_s')} s, middle {statistics.median(x['first_row_s'] for x in r)}  "
              f"log {show('log_mb')} MB of {show('most_log_mb')}  ms for each MB {each}  saves in the replay {show('saves_in_replay')}  "
              f"copied {show('copied_tables')}, by a statement {show('copied_by_statement')}  longest hold {show('longest_hold_ms')} ms  rows right {show('rows_right')}  reached {show('reached')}")
print("END", flush=True)
sys.exit(0 if all(x["rows_right"] for r in found.values() for x in r) else 1)
