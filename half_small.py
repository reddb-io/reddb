"""Which statements of many rows can be seen, or kept after a kill, only in part?
usage: half_small.py SECONDS KILLS RED

One client repeats the statement on the same rows; three others ask for COUNT(*) and SUM(v) in one statement.
The statement changes a group of N rows as a whole, so both numbers must always be a multiple of N."""
import collections, os, sys, tempfile, threading, time
import psycopg2
import bench_common as common

SECONDS, KILLS, RED = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
PORT = 56700

def values(first, n, v=1): return ", ".join(f"({i}, {v})" for i in range(first, first + n))

class Case:
    """`make` gives the statements before each repetition and the one that is watched."""
    def __init__(self, name, rows, make, setup=(), kills=False, look="SELECT COUNT(*), SUM(v) FROM {t}"):
        self.name, self.rows, self.make, self.setup, self.kills, self.look = name, rows, make, setup, kills, look

def update(n): return lambda t, k: ((), f"UPDATE {t} SET v = v + 1 WHERE id >= 0")
def insert(n): return lambda t, k: ((), f"INSERT INTO {t} (id, v) VALUES " + values((k + 1) * n, n))
def conflict(n): return lambda t, k: ((), f"INSERT INTO {t} (id, v) VALUES " + values(0, n) + f" ON CONFLICT (id) DO UPDATE SET v = {t}.v + 1")
def delete(n): return lambda t, k: ((f"INSERT INTO {t} (id, v) VALUES " + values((k + 1) * n, n),) if n <= 5000 else (), f"DELETE FROM {t} WHERE id >= {(k + 1) * n} AND id < {(k + 2) * n}")
def copy(n): return lambda t, k: ((), f"INSERT INTO {t} (id, v) SELECT id + {(k + 1) * n}, v FROM source_{n}")

CASES = [Case(f"UPDATE of {n}", n, update(n)) for n in (2, 10, 1000, 2048)]
CASES += [Case(f"INSERT of {n}", n, insert(n), kills=n == 20000) for n in (2, 1000, 20000)]
CASES += [Case(f"INSERT ... ON CONFLICT DO UPDATE of {n}", n, conflict(n), kills=n == 5000) for n in (10, 1000, 5000)]
CASES += [Case(f"DELETE of {n}", n, delete(n)) for n in (10, 1000)]
CASES += [Case(f"INSERT ... SELECT of {n}", n, copy(n), kills=n == 20000) for n in (1000, 20000)]
def joined(n): return lambda t, k: ((), f"UPDATE {t} SET v = {t}.v + 1 FROM source_{n} WHERE {t}.id = source_{n}.id")
CASES = [Case(f"UPDATE of {n}", n, update(n), kills=n >= 2048) for n in (2, 10, 1000, 2048, 5000, 20000)]
CASES += [Case(f"UPDATE ... FROM of {n}", n, joined(n), kills=n == 5000) for n in (2, 1000, 5000)]

class Reader(threading.Thread):
    def __init__(self, sql, rows):
        super().__init__(); self.sql, self.rows, self.stop, self.answers, self.half, self.error = sql, rows, threading.Event(), 0, [], None
        self.cur = common.cursor(PORT)
    def run(self):
        try:
            while not self.stop.is_set():
                self.cur.execute(self.sql); count, value = (int(x or 0) for x in self.cur.fetchone()); self.answers += 1
                if count % self.rows or value % self.rows: self.half.append((count, value))
        except psycopg2.Error as error: self.error = str(error).splitlines()[0]

class Writer(threading.Thread):
    def __init__(self, case, table, first):
        super().__init__(); self.case, self.table, self.k, self.stop, self.done, self.error = case, table, first, threading.Event(), 0, None
        self.cur = common.cursor(PORT)
    def run(self):
        try:
            while not self.stop.is_set() and self.done * self.case.rows < 600_000 * (1 if 'INSERT' in self.case.name and 'CONFLICT' not in self.case.name else 100):
                before, sql = self.case.make(self.table, self.k)
                for s in before: self.cur.execute(s)
                self.cur.execute(sql)
                if self.cur.rowcount != self.case.rows: self.error = f"{self.cur.rowcount} rows instead of {self.case.rows}"; return
                self.done += 1; self.k += 1
        except psycopg2.Error as error: self.error = (str(error).splitlines() or ["connection lost"])[0]

table_lines, failed = [], 0
with tempfile.TemporaryDirectory() as folder:
    log = 0; server = common.start_red(RED, folder, PORT, f"{folder}/log0")
    for number, case in enumerate(CASES):
        cur, t = common.cursor(PORT), f"t{number}"
        cur.execute(f"CREATE TABLE {t} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
        for a in range(0, case.rows, 5000): cur.execute(f"INSERT INTO {t} (id, v) VALUES " + values(a, min(5000, case.rows - a)))
        if "SELECT" in case.name or "FROM" in case.name:
            s = f"source_{case.rows}"; cur.execute(f"CREATE TABLE {s} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
            for a in range(0, case.rows, 5000): cur.execute(f"INSERT INTO {s} (id, v) VALUES " + values(a, min(5000, case.rows - a)))
        common.save(PORT)
        look = case.look.format(t=t); readers = [Reader(look, case.rows) for _ in range(3)]; writer = Writer(case, t, 0)
        for r in readers: r.start()
        begin = time.monotonic(); writer.start(); writer.join(SECONDS); writer.stop.set(); writer.join(); lasted = time.monotonic() - begin
        for r in readers: r.stop.set()
        for r in readers: r.join()
        errors = [e for e in [writer.error] + [r.error for r in readers] if e]
        half = [h for r in readers for h in r.half]; answers = sum(r.answers for r in readers)
        # A statement RedDB does not know is no result and is said so.
        state = f"FAILED {errors[0]}" if errors else "in part" if half else "never in part"
        if errors: failed += 1
        print(f"READ {case.name}: {writer.done} statements, {answers} answers, {len(half)} in part, first {half[:4]} | {state}", flush=True)
        kept = tried = 0
        if case.kills and not errors:
            took = lasted / max(1, writer.done); first = writer.k
            for turn in range(KILLS):
                writer = Writer(case, t, first); writer.start(); time.sleep(took * (0.3 + 0.61 * turn)); server.kill(); server.wait(); writer.join(); log += 1
                begin = time.monotonic(); server = common.start_red(RED, folder, PORT, f"{folder}/log{log}"); tried += 1; print(f"  start after a kill: {time.monotonic() - begin:.1f} s", flush=True)
                cur = common.cursor(PORT); cur.execute(look); count, value = (int(x or 0) for x in cur.fetchone())
                bad = bool(count % case.rows or value % case.rows); kept += bad; first = writer.k + 2
                print(f"KILL {case.name}: after {writer.done} statements, {count} rows, sum {value}, {'IN PART' if bad else 'whole'}", flush=True)
                if bad or "INSERT of" in case.name or "SELECT" in case.name:
                    cur.execute(f"DELETE FROM {t} WHERE id >= {case.rows}"); cur.execute(f"UPDATE {t} SET v = 1 WHERE id >= 0")
        table_lines.append(f"| {case.name} | {writer.done if not case.kills else ''} | {answers} | {len(half)} | {tried or ''} | {kept if tried else ''} | {state} |")
        common.cursor(PORT).execute(f"DROP TABLE {t}")
    server.terminate(); server.wait(timeout=600)
print("\n| Statement | done | answers | in part | kills | kept in part | |\n|---|---:|---:|---:|---:|---:|---|"); print("\n".join(table_lines))
print(f"RESULT done, {failed} cases failed", flush=True)
