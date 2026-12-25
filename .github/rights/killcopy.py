"""killcopy.py RED ROUNDS SEED: kill -9 inside the background copy of a table while writers change it.

Every round adds 17,000 rows with one INSERT, so that the server no longer knows which rows changed, and
writes on until the log says that the table is copied. The process is killed up to two seconds after that.
The next start must show every confirmed INSERT, UPDATE and DELETE, and nothing twice. Made-up data."""
import json, os, random, re, secrets, shutil, signal, subprocess, sys, threading, time, urllib.request

RED, ROUNDS, SEED = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
PORT, WORK, KEYS = 16100, os.path.abspath("killed"), 200
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV |= {"RUST_LOG": "info", "REDDB_MEMORY_BUDGET": str(512 * 1024 * 1024)}
NOTE, dice = secrets.token_hex(100), random.Random(SEED)


def ask(sql):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=120) as answer:
        found = json.loads(answer.read())
    if not found.get("ok", True):
        raise RuntimeError(f"REFUSED {sql[:80]}: {str(found)[:300]}")
    return [r["values"] for r in found["result"]["records"]]


def number(sql):
    return int(next(iter(ask(sql)[0].values())))


def start(table):
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen([RED, "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    why = "no answer"
    for _ in range(3000):
        if process.poll() is not None:
            break
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health/live", timeout=5).read()
            if table:
                ask("SELECT id FROM t WHERE id = 1")
            return process
        except (OSError, RuntimeError) as error:
            why = error
            time.sleep(.1)
    raise SystemExit(f"FAILED the server does not start: {why}\n" + open(WORK + "/log", errors="replace").read()[-3000:])


def insert(first, rows):
    return "INSERT INTO t (id, amount, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(first, first + rows))


shutil.rmtree(WORK, True)
os.makedirs(WORK)
process = start(False)
ask("CREATE TABLE t (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, note TEXT NOT NULL)")
ask("CREATE INDEX t_amount ON t (amount)")
next_id, confirmed, gone, amounts = 1, 0, set(), {k: 0 for k in range(1, KEYS + 1)}
for _ in range(40):
    ask(insert(next_id, 1000))
    next_id, confirmed = next_id + 1000, confirmed + 1000
in_copy = after_copy = 0
for round_ in range(ROUNDS):
    lock, stop, open_, seen = threading.Lock(), threading.Event(), {}, os.path.getsize(WORK + "/log")
    ask(insert(next_id, 17_000))
    next_id, confirmed = next_id + 17_000, confirmed + 17_000
    delete_next = [KEYS + 1 + round_ * 1000]
    changed = [0, 0, 0]

    def inserts():
        global next_id, confirmed
        while not stop.is_set():
            with lock:
                first = next_id
                next_id += 1000
                open_[first] = 1000
            try:
                ask(insert(first, 1000))
            except RuntimeError:
                raise
            except Exception:
                return
            with lock:
                del open_[first]
                confirmed += 1000
                changed[0] += 1000

    updating, deleting = [None], [None]

    def updates():
        turn = random.Random(round_)
        while not stop.is_set():
            key = updating[0] = turn.randint(1, KEYS)
            try:
                ask(f"UPDATE t SET amount = amount + 1 WHERE id = {key}")
            except RuntimeError:
                raise
            except Exception:
                return
            amounts[key] += 1
            updating[0] = None
            changed[1] += 1

    def deletes():
        while not stop.is_set() and delete_next[0] < KEYS + 1 + round_ * 1000 + 900:
            key = deleting[0] = delete_next[0]
            try:
                ask(f"DELETE FROM t WHERE id = {key}")
            except RuntimeError:
                raise
            except Exception:
                return
            gone.add(key)
            deleting[0] = None
            delete_next[0] += 1
            changed[2] += 1

    threads = [threading.Thread(target=work) for work in (inserts, inserts, inserts, updates, deletes)]
    [t.start() for t in threads]
    began, copied = time.time(), False
    while time.time() - began < 120 and not copied:
        time.sleep(.01)
        with open(WORK + "/log", "rb") as log:
            log.seek(seen)
            copied = b"a whole collection is copied" in log.read()
    before = list(changed)
    wait = dice.random() ** 2 * 2
    time.sleep(wait)
    process.send_signal(signal.SIGKILL)
    process.wait()
    stop.set()
    [t.join() for t in threads]
    with open(WORK + "/log", "rb") as log:
        log.seek(seen)
        text = re.sub(rb"\x1b\[[0-9;]*m", b"", log.read())
    ended = b"off-lock volume delta checkpoint completed" in text.split(b"a whole collection is copied")[-1] if copied else False
    in_copy += copied and not ended
    after_copy += copied and ended
    process = start(True)
    problems = []
    for first, rows in open_.items():
        there = number(f"SELECT COUNT(*) AS n FROM t WHERE id >= {first} AND id < {first + rows}")
        if there not in (0, rows):
            problems.append(f"{there} of {rows} rows of one INSERT from {first}")
        confirmed += there
    for key, amount in amounts.items():
        now = ask(f"SELECT amount FROM t WHERE id = {key}")
        now = [int(r["amount"]) for r in now]
        if now != [amount] and not (key == updating[0] and now == [amount + 1]):
            problems.append(f"row {key} has {now}, confirmed {amount}")
        if now:
            amounts[key] = now[0]
    key = deleting[0]
    if key and not ask(f"SELECT id FROM t WHERE id = {key}"):
        gone.add(key)
    total = number("SELECT COUNT(*) AS n FROM t")
    if total != confirmed - len(gone):
        problems.append(f"{total} rows, confirmed {confirmed - len(gone)}")
    ids = number("SELECT COUNT(DISTINCT id) AS n FROM t WHERE id < 60000") if round_ % 5 == 4 else None
    if ids is not None and ids != number("SELECT COUNT(*) AS n FROM t WHERE id < 60000"):
        problems.append("ids twice")
    print(f"ROUND {round_} copy {'seen' if copied else 'NOT SEEN'}, killed {wait:.2f} s later, {'after its end' if ended else 'inside'}, "
          f"rows meanwhile {[b - a for a, b in zip(before, changed)]}, {total} rows, {'FAILED ' + str(problems[:5]) if problems else 'all there'}", flush=True)
    if problems:
        raise SystemExit("FAILED")
process.terminate()
if process.wait(300):
    raise SystemExit("FAILED the server does not stop in order")
print(f"END {ROUNDS} rounds, killed inside the copy {in_copy}, after it {after_copy}", flush=True)
if in_copy < ROUNDS // 3:
    raise SystemExit("FAILED too few kills inside the copy")
