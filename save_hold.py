"""Writers of table b beside a large statement on table a: rate, longest wait, and who held the lock of the store.
usage: store_lock.py ROUNDS SECONDS ROWS PG_BIN RED

RED is built with fence_probe2.py. The writers get a new table in every window, except in the lines "a large table".
For the longest wait of each window it says which part of it the lock was held, and by whom. Every window starts after a confirmed save. Every window ends with a
count: what pgbench counted as done must be in the table, or the line says WRONG."""
import collections, os, re, statistics, subprocess, sys, tempfile, threading, time
import psycopg2
import bench_common as common

ROUNDS, SECONDS, ROWS, PG, RED = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], os.path.abspath(sys.argv[5])
PORT = 56500
BIG = 200_000
TABLES = 8
wrong = 0

def cursor(): return common.cursor(PORT)
def one(sql): return common.one(PORT, sql)
def save(): return common.save(PORT)

def holds(path):
    """(start, end, place) of every hold from 5 ms on, in seconds of the day."""
    found = []
    for line in open(path + ".holds") if os.path.exists(path + ".holds") else ():
        part = line.rstrip("\n").split("\t")
        if len(part) == 3: end = int(part[0]) / 1e6; found.append((end - int(part[1]) / 1e6, end, part[2]))
    return found

STEPS = ("checkpoint held writers", "checkpoint republishes a whole collection", "a whole collection is copied ahead", "checkpoint applied cold delta")
def steps(log, since):
    """What the saves wrote into the log since this place in it."""
    with open(log, errors="replace") as f:
        f.seek(since)
        return [re.sub(r"\x1b\[[0-9;]*m", "", line.strip()) for line in f if any(step in line for step in STEPS)]

def worth(line):
    m = re.search(r"(?:held_ms|data_ms)=(\d+)", re.sub(r"\s*=\s*", "=", line)); return not m or int(m[1]) >= 200

def probe(path):
    """Cumulated sums by (hold or wait, kind, place, holder)."""
    time.sleep(0.5); seen = {}
    for line in open(path):
        part = line.rstrip("\n").split("\t")
        if len(part) == 7: seen[tuple(part[:4])] = (int(part[4]), int(part[5]), int(part[6]))
    return seen

class Beside(threading.Thread):
    """One client that repeats a large statement on table a until it is told to stop."""
    def __init__(self, kind):
        super().__init__(); self.kind, self.stop, self.times, self.error = kind, threading.Event(), [], None
    def run(self):
        global next_row, next_delete
        cur, turn = cursor(), 0
        while not self.stop.is_set():
            if self.kind == "UPDATE":
                # Another part of the table each time, so no row is changed again and again.
                low = turn * BIG % ROWS; sql, rows = f"UPDATE a SET v = v + 1 WHERE id >= {low} AND id < {low + BIG}", BIG
            elif self.kind == "UPDATE of 2,000":
                low = turn * 2000 % ROWS; sql, rows = f"UPDATE a SET v = v + 1 WHERE id >= {low} AND id < {low + 2000}", 2000
            elif self.kind == "UPDATE in BEGIN":
                low = turn * BIG % ROWS; sql, rows = f"UPDATE a SET v = v + 1 WHERE id >= {low} AND id < {low + BIG}", BIG
            elif self.kind == "DELETE":
                sql, rows = f"DELETE FROM d WHERE id >= {next_delete} AND id < {next_delete + BIG}", BIG
                if next_delete >= next_filled: return
                next_delete += BIG
            else:
                sql = "INSERT INTO a (id, v, note) VALUES " + ", ".join(f"({i}, 0, 'note {i}')" for i in range(next_row, next_row + 5000)); rows = 5000; next_row += 5000
            start = time.monotonic()
            try:
                if self.kind == "UPDATE in BEGIN": cur.execute("BEGIN")
                cur.execute(sql); done = cur.rowcount
                if self.kind == "UPDATE in BEGIN": cur.execute("COMMIT")
            except psycopg2.Error as error: self.error = str(error).splitlines()[0]; return
            if done != rows: self.error = f"{done} rows instead of {rows}"; return
            self.times.append(time.monotonic() - start); turn += 1

def pgbench(folder, script, clients, base):
    open(f"{folder}/s.sql", "w").write(script)
    for f in os.listdir(folder):
        if f.startswith("log."): os.unlink(f"{folder}/{f}")
    r = subprocess.run([f"{PG}/pgbench", "-n", "-M", "simple", "-h", "127.0.0.1", "-p", str(PORT), "-U", "reddb", "-c", str(clients), "-j", str(min(clients, 2)), "-T", str(SECONDS), "-D", f"n={base}", "-l", f"--log-prefix={folder}/log", "-f", f"{folder}/s.sql", "reddb"], capture_output=True, text=True, timeout=SECONDS + 600)
    if r.returncode: print("FAILED", r.stderr[-600:], flush=True); sys.exit(1)
    done = int(re.search(r"transactions actually processed: (\d+)", r.stdout)[1])
    took, ends = [], []
    for f in os.listdir(folder):
        if not f.startswith("log."): continue
        for line in open(f"{folder}/{f}"):
            part = line.split(); took.append(int(part[2])); ends.append((int(part[2]) / 1e6, int(part[4]) + int(part[5]) / 1e6))
    took.sort()
    assert len(took) == done, (len(took), done)
    return done, took, max(ends)

# Every client counts on from its own start, so the keys are new and grow.
def insert(table): return f"\\set n :n + 1\n\\set id :client_id * 10000000000 + :n\nINSERT INTO {table} (id, v) VALUES (:id, 1);\n"
def update(table): return f"\\set id random(0, 1249) * 8 + :client_id\nUPDATE {table} SET v = v + 1 WHERE id = :id;\n"

results = collections.defaultdict(list)
def window(folder, path, turn, name, script, clients, beside=None, counted=None, changed=None):
    global base, wrong, next_filled, next_delete
    if beside == "DELETE":
        # Rows that are only there to be deleted.
        next_delete = next_filled; fill("d", next_filled, next_filled + ROWS * 2, True); next_filled += ROWS * 2
    saved = save()
    table = counted or changed
    count = lambda: sum(one(f"SELECT {'COUNT(*)' if counted else 'SUM(v)'} FROM {t}") for t in table)
    before_rows = count(); before = probe(path); other = Beside(beside) if beside else None
    if other: other.start(); time.sleep(0.3)
    log_at, clock = os.path.getsize(log), time.time()
    start = time.monotonic(); done, took, (worst, worst_end) = pgbench(folder, script, clients, base); seconds = time.monotonic() - start
    base += 10_000_000
    if other: other.stop.set()
    after = probe(path)
    if other: other.join()
    grown = count() - before_rows
    state = "right" if grown == done else f"WRONG: {grown} in the table, {done} confirmed"
    if grown != done: wrong += 1
    if other and other.error: state += f", beside it FAILED: {other.error}"; wrong += 1
    each = lambda p: took[min(len(took) - 1, int(p * len(took)))] / 1000
    print(f"WINDOW {name} | turn {turn} | {done / seconds:,.0f}/s | middle {each(.5):.2f} ms, 99% {each(.99):.1f} ms, longest {took[-1] / 1000:,.0f} ms | {seconds:.0f} s | save before it {saved:.1f} s | {state}", flush=True)
    if other and other.times: print(f"  beside it: {len(other.times)} statements in {sum(other.times):.1f} s, middle {statistics.median(other.times):.2f} s, longest {max(other.times):.2f} s", flush=True)
    diff = {k: (v[0] - before.get(k, (0, 0, 0))[0], v[1] - before.get(k, (0, 0, 0))[1]) for k, v in after.items()}
    busy = seconds * clients * 1e9
    for key, (n, nanos) in sorted(diff.items(), key=lambda x: -x[1][1])[:14]:
        if nanos > 5e6: print(f"  {key[0].upper()} {key[1]} {key[2]} <- {key[3]}: {n} times, {nanos / 1e9:.2f} s, {100 * nanos / busy:.0f}% of the time of all clients", flush=True)
    # The longest wait, split among the holders of the lock. What is left is no wait for the lock.
    parts, all_holds = collections.Counter(), holds(path)
    for a, b, place in all_holds:
        common = min(b, worst_end) - max(a, worst_end - worst)
        if common > 0: parts[place] += common
    held = sum(parts.values())
    print(f"  LONGEST {worst:.2f} s: the lock was held {held:.2f} s of it ({', '.join(f'{place} {s:.2f} s' for place, s in parts.most_common(4))}), not held {worst - held:.2f} s", flush=True)
    print(f"  {sum(t > 1e6 for t in took)} waits above 1 s, {sum(t > 9.9e6 for t in took)} above 9.9 s", flush=True)
    for a, b, place in sorted((h for h in all_holds if h[1] > clock), key=lambda h: h[0] - h[1])[:5]:
        if b - a > 0.2: print(f"  ONE HOLD {b - a:6.2f} s {place}, from {a - clock:.1f} s after the start", flush=True)
    for line in [l for l in steps(log, log_at) if worth(l)][:14]: print(f"  LOG {line[:520]}", flush=True)
    results[name].append((done / seconds, each(.5), each(.99), took[-1] / 1000))

next_row, next_delete, next_filled, base = 10_000_000, 0, 0, 0
with tempfile.TemporaryDirectory() as folder:
    path, log = f"{folder}/probe", f"{folder}/server.log"; open(log, "w").close(); made = 0
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--log-level", "info,reddb_server::storage::unified::store=debug", "--pg-bind", f"127.0.0.1:{PORT}", "--http-bind", f"127.0.0.1:{PORT + 1}"], env={**os.environ, "RED_FENCE_PROBE": path}, stdout=open(log, "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        try: cur = cursor(); break
        except psycopg2.Error: time.sleep(0.1)
    else: raise SystemExit("no server")
    def fill(table, first, end, note):
        for a in range(first, end, 5000):
            cur.execute(f"INSERT INTO {table} (id, v{', note' if note else ''}) VALUES " + ", ".join(f"({i}, 0, 'note {i}')" if note else f"({i}, 0)" for i in range(a, min(a + 5000, end))))
    cur.execute("CREATE TABLE a (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    cur.execute("CREATE TABLE d (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    fill("a", 0, ROWS, True)
    print(f"FILLED {ROWS} rows in a", flush=True)
    cur.execute("CREATE TABLE large (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
    fill("large", 100_000_000_000, 100_000_000_000 + ROWS, False)
    print(f"FILLED {ROWS} rows in large", flush=True)
    for turn in range(ROUNDS):
        for clients in (1, 8):
            who = f"{clients} client{'s' if clients > 1 else ''}"
            window(folder, path, turn, f"{who} insert into a large table, alone", insert("large"), clients, counted=["large"])
            for beside in (None, "UPDATE", "UPDATE in BEGIN", "UPDATE of 2,000", "DELETE", "INSERT of 5,000"):
                made += 1; cur.execute(f"CREATE TABLE b{made} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
                window(folder, path, turn, f"{who} insert into a new table, {f'beside {beside}' if beside else 'alone'}", insert(f"b{made}"), clients, beside, counted=[f"b{made}"])
    p.terminate(); p.wait(timeout=600)
print("\n| | per second, middle of the turns | lowest and highest | middle ms | 99% ms | longest ms, worst turn |\n|---|---:|---:|---:|---:|---:|")
for name, rows in results.items():
    rate = [r[0] for r in rows]
    print(f"| {name} | {statistics.median(rate):,.0f} | {min(rate):,.0f} to {max(rate):,.0f} | {statistics.median(r[1] for r in rows):.2f} | {statistics.median(r[2] for r in rows):.1f} | {max(r[3] for r in rows):,.0f} |")
print(f"RESULT {'done' if not wrong else f'{wrong} windows WRONG'}", flush=True)
sys.exit(1 if wrong else 0)
