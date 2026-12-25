"""Writers of table b beside a large statement on table a: rate, longest wait, and who held the lock of the store.
usage: store_lock.py ROUNDS SECONDS ROWS PG_BIN RED

RED is built with fence_probe.py. Every window starts after a confirmed save. Every window ends with a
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
    took = sorted(int(line.split()[2]) for f in os.listdir(folder) if f.startswith("log.") for line in open(f"{folder}/{f}"))
    assert len(took) == done, (len(took), done)
    return done, took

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
    start = time.monotonic(); done, took = pgbench(folder, script, clients, base); seconds = time.monotonic() - start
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
    results[name].append((done / seconds, each(.5), each(.99), took[-1] / 1000))

next_row, next_delete, next_filled, base = 10_000_000, 0, 0, 0
with tempfile.TemporaryDirectory() as folder:
    path = f"{folder}/probe"
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{PORT}", "--http-bind", f"127.0.0.1:{PORT + 1}"], env={**os.environ, "RED_FENCE_PROBE": path}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(600):
        try: cur = cursor(); break
        except psycopg2.Error: time.sleep(0.1)
    else: raise SystemExit("no server")
    def fill(table, first, end, note):
        for a in range(first, end, 5000):
            cur.execute(f"INSERT INTO {table} (id, v{', note' if note else ''}) VALUES " + ", ".join(f"({i}, 0, 'note {i}')" if note else f"({i}, 0)" for i in range(a, min(a + 5000, end))))
    cur.execute("CREATE TABLE a (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    cur.execute("CREATE TABLE d (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    cur.execute("CREATE TABLE b (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
    fill("a", 0, ROWS, True)
    for t in range(TABLES):
        for kind in "iu": cur.execute(f"CREATE TABLE {kind}{t} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
        fill(f"u{t}", 0, 10_000, False)
    print(f"FILLED {ROWS} rows in a", flush=True)
    for turn in range(ROUNDS):
        for clients in (1, 8):
            who = f"{clients} client{'s' if clients > 1 else ''} insert into b"
            window(folder, path, turn, f"{who}, alone", insert("b"), clients, counted=["b"])
            for beside in ("UPDATE", "UPDATE in BEGIN", "UPDATE of 2,000", "DELETE", "INSERT of 5,000"):
                window(folder, path, turn, f"{who}, beside {beside}", insert("b"), clients, beside, counted=["b"])
        # The same work on one table and on eight: only the table lock should differ.
        window(folder, path, turn, "8 clients insert into one table", insert("i0"), 8, counted=["i0"])
        window(folder, path, turn, "8 clients insert into 8 tables", insert("i:client_id"), 8, counted=[f"i{t}" for t in range(TABLES)])
        window(folder, path, turn, "8 clients change one row each in one table", update("u0"), 8, changed=["u0"])
        window(folder, path, turn, "8 clients change one row each in 8 tables", update("u:client_id"), 8, changed=[f"u{t}" for t in range(TABLES)])
    p.terminate(); p.wait(timeout=600)
print("\n| | per second, middle of the turns | lowest and highest | middle ms | 99% ms | longest ms, worst turn |\n|---|---:|---:|---:|---:|---:|")
for name, rows in results.items():
    rate = [r[0] for r in rows]
    print(f"| {name} | {statistics.median(rate):,.0f} | {min(rate):,.0f} to {max(rate):,.0f} | {statistics.median(r[1] for r in rows):.2f} | {statistics.median(r[2] for r in rows):.1f} | {max(r[3] for r in rows):,.0f} |")
print(f"RESULT {'done' if not wrong else f'{wrong} windows WRONG'}", flush=True)
sys.exit(1 if wrong else 0)
