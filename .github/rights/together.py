"""together.py CLIENT name=RED ...: how long writers wait when many tables are due in one save.

16 tables that grow together, saved with 12,500 or 22,000 rows; 1 table; one growing table beside 200 of 1,300 rows.
One-row INSERTs, 48 connections, loopback, made-up data, 3 cores for the server."""
import glob, json, os, re, secrets, shutil, signal, subprocess, sys, threading, time, urllib.request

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
    return len(all_), dict(saves=len(held), copies=copies, held_ms=sum(held), longest_hold_ms=max(held, default=0))


def client(seconds, rows, first, tables):
    out = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", "0,100", "48", "2", str(seconds), str(rows), str(first), str(tables)],
                         env=dict(ENV, TOKEN="", FORM="$1"), capture_output=True, text=True).stdout.splitlines()
    counts = [int(l) for l in out if l.strip().isdigit()]
    done = json.loads(out[-1])
    print("  SECONDS", [b - a for a, b in zip(counts, counts[1:])], flush=True)
    return dict(per_s=round((counts[-1] - counts[0]) / seconds), **{k: done[k] for k in ("p99_us", "p999_us", "longest_us", "random_us")}), done["all"]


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
}
found = {}
names = [n for n, _ in PROGRAMS]
for turn, (name, red) in enumerate(PROGRAMS + PROGRAMS[::-1]):
    for number, (case, c) in enumerate(CASES.items()):
        shutil.rmtree(WORK, True)
        os.makedirs(WORK)
        process = start(red, False)
        for n in range(c["tables"]):
            table(f"t{n}", c["rows"])
        for n in range(c["small"]):
            table(f"s{n}", 1_000)
        http("/checkpoint", {})
        for n in range(c["small"]):
            ask(insert(f"s{n}", 1_001, 300))
        read = saves(0)[0]
        watch = Watch()
        result, all_ = client(45, c["rows"], c["rows"] + 1, c["tables"])
        result["log_mb"] = watch.end()
        time.sleep(3)
        result["saves"] = saves(read)[1]
        new = [re.sub(r"^(\S+)\s+(DEBUG|INFO|WARN)\s+\S+", r"\1", l) for l in lines()[read:]]
        first_save = [l.strip()[11:240] for l in new if "held writers" in l and int(re.search(r"held_ms=(\d+)", l).group(1)) >= 50 or "republishes a whole" in l and "red." not in l][:6]
        process.send_signal(signal.SIGKILL)
        process.wait()
        process = start(red, True)
        rows = sum(int(ask(f"SELECT COUNT(*) AS n FROM t{n}")[0]["n"]) for n in range(c["tables"]))
        # The load sent all_ rows; those of the last instant may or may not have an answer.
        expected = c["tables"] * c["rows"] + all_
        small = {int(ask(f"SELECT COUNT(*) AS n FROM s{n}")[0]["n"]) for n in range(c["small"])}
        result["rows_missing"] = expected - rows
        ok = rows >= expected and small <= {1_300}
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
            print(f"{key:28} {name:7} {r['per_s']:>7}/s  99.9% {r['p999_us']}  longest {r['longest_us']} us  random wait {r['random_us']} us  longest hold {r['saves']['longest_hold_ms']} ms  held {r['saves']['held_ms']} ms  saves {r['saves']['saves']}  log {r['log_mb']} MB  missing {r['rows_missing']}", flush=True)
print("END", flush=True)
