"""grown.py CLIENT name=RED ...: a table that changed more rows than the list of changed rows holds.

Case "one-row": a table saved with 12,500 rows, then one-row INSERTs and a mix, 48 connections, then a kill.
Case "large": INSERTs with 20,000 rows each from 4 connections into one table, then CHECKPOINT.
Loopback, made-up data, 3 cores for the server."""
import glob, json, os, re, secrets, shutil, signal, subprocess, sys, threading, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[2:]]
PORT, WORK = 16100, os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["REDDB_HTTP_HANDLER_TIMEOUT_MS"] = "600000"  # the longest holds of main are longer than the 30 s one call may take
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


def start(red, table):
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    for _ in range(3000):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            if table:
                ask("SELECT id FROM t0 WHERE id = 1")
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
        while self.on:
            self.longest = max(self.longest, log_mb())
            time.sleep(.25)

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


def client(kind, seconds, first):
    out = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, "48", "2", str(seconds), "12500", str(first), "1"],
                         env=dict(ENV, TOKEN="", FORM="$1"), capture_output=True, text=True).stdout.splitlines()
    counts = [int(l) for l in out if l.strip().isdigit()]
    done = json.loads(out[-1])
    print("  SECONDS", [b - a for a, b in zip(counts, counts[1:])], flush=True)
    return dict(per_s=round((counts[-1] - counts[0]) / seconds), **{k: done[k] for k in ("p50_us", "p99_us", "p999_us", "longest_us", "random_us")}), done["all"]


def table(rows):
    ask("CREATE TABLE t0 (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    for first in range(1, rows + 1, 500):
        ask(insert(first, 500))


NOTE = secrets.token_hex(100)


def insert(first, rows):
    return "INSERT INTO t0 (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{i:010}{NOTE[10:]}')" for i in range(first, first + rows))


found = {}
names = [n for n, _ in PROGRAMS]
os.makedirs("whole", exist_ok=True)
for turn, (name, red) in enumerate(PROGRAMS + PROGRAMS[::-1]):
    for case in os.environ.get("CASES", "one-row large").split():
        shutil.rmtree(WORK, True)
        os.makedirs(WORK)
        process = start(red, False)
        table(12_500)
        http("/checkpoint", {})
        read = saves(0)[0]
        if case == "one-row":
            first = 12_501
            for step, kind, seconds in (("INSERT", "0,100", 60), ("mix", "15,10", 45)):
                watch = Watch()
                result, all_ = client(kind, seconds, first)
                first += all_
                result["log_mb"] = watch.end()
                read, result["saves"] = saves(read)
                found.setdefault((case + " " + step, name), []).append(result)
                print("CASE", turn, name, step, json.dumps(result), flush=True)
            process.send_signal(signal.SIGKILL)
            process.wait()
            began = time.time()
            process = start(red, True)
            took = round(time.time() - began, 1)
            found.setdefault((case + " start after a kill, s", name), []).append(took)
            print("CASE", turn, name, "start after a kill", took, "s,", ask("SELECT COUNT(*) AS n FROM t0"), "rows", flush=True)
        else:
            began, lock, state, waits = time.time(), threading.Lock(), [12_501], []

            def load():
                while time.time() - began < 60:
                    with lock:
                        first = state[0]
                        state[0] += 20_000
                    text = insert(first, 20_000)
                    sent = time.time()
                    ask(text)
                    waits.append(time.time() - sent)

            watch = Watch()
            threads = [threading.Thread(target=load) for _ in range(4)]
            [t.start() for t in threads]
            [t.join() for t in threads]
            loaded = time.time() - began
            http("/checkpoint", {})
            saved = time.time() - began
            rows = state[0] - 12_501
            result = dict(rows=rows, per_s=round(rows / loaded), until_saved_per_s=round(rows / saved), checkpoint_s=round(saved - loaded, 1),
                          longest_s=round(max(waits), 2), log_mb=watch.end(), saves=saves(read)[1])
            counted = ask("SELECT COUNT(*) AS n FROM t0")
            found.setdefault((case, name), []).append(result)
            print("CASE", turn, name, case, json.dumps(result), counted, flush=True)
        print("  LOG", *[l.strip()[:300] for l in lines() if " WARN " in l or " ERROR " in l or "copied ahead" in l or "off-lock volume" in l][-14:], sep="\n    ", flush=True)
        os.makedirs("whole", exist_ok=True)
        shutil.copy(WORK + "/log", f"whole/{turn}-{name}-{case}.log")
        process.kill()
        process.wait()
print("SUMMARY")
for key in dict.fromkeys(k for k, _ in found):
    for name in names:
        for result in found[key, name]:
            print(f"{key:34} {name:6} {json.dumps(result)}", flush=True)
print("END", flush=True)
