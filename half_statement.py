"""Is a large statement seen, or kept after a kill, only in part?
usage: half_statement.py READS KILLS RED

Reads: one client changes 200,000 rows, two others ask again and again for the sum in one statement. Every answer
must be the one before or the one after. Kills: the server is killed (SIGKILL) inside the statement and started
again; the same must be true. The same statement inside BEGIN is the control: it must never be seen in part."""
import collections, os, sys, tempfile, threading, time
import psycopg2
import bench_common as common

READS, KILLS, RED = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
PORT, BIG = 56600, 200_000

def fill(first, end):
    cur = common.cursor(PORT)
    for a in range(first, end, 5000):
        cur.execute("INSERT INTO a (id, v, note) VALUES " + ", ".join(f"({i}, 1, 'note {i}')" for i in range(a, a + 5000)))
    cur.connection.close()

def total(cur):
    # An empty table has no sum.
    cur.execute("SELECT COUNT(*), SUM(v) FROM a"); rows, value = cur.fetchone()
    return int(rows), int(value or 0)

class Statement(threading.Thread):
    def __init__(self, kind, low):
        super().__init__(); self.kind, self.low, self.ok, self.error, self.took = kind, low, False, None, 0
        self.cur = common.cursor(PORT)
    def run(self):
        where = f"WHERE id >= {self.low} AND id < {self.low + BIG}"
        sql = f"DELETE FROM a {where}" if self.kind.startswith("DELETE") else f"UPDATE a SET v = v + 1 {where}"
        start = time.monotonic()
        try:
            if "BEGIN" in self.kind: self.cur.execute("BEGIN")
            self.cur.execute(sql); done = self.cur.rowcount
            if "BEGIN" in self.kind: self.cur.execute("COMMIT")
            self.ok = done == BIG
            if not self.ok: self.error = f"{done} rows instead of {BIG}"
        except psycopg2.Error as error: self.error = (str(error).splitlines() or ["connection lost"])[0]
        self.took = time.monotonic() - start

class Reader(threading.Thread):
    def __init__(self):
        super().__init__(); self.stop, self.answers, self.error = threading.Event(), [], None; self.cur = common.cursor(PORT)
    def run(self):
        try:
            while not self.stop.is_set(): self.answers.append(total(self.cur))
        except psycopg2.Error as error: self.error = str(error)

KINDS = ("UPDATE", "UPDATE in BEGIN", "DELETE", "DELETE in BEGIN")
seen, broken = collections.Counter(), 0
low = 0          # rows [low, low + BIG) are the ones in use
with tempfile.TemporaryDirectory() as folder:
    log = 0
    server = common.start_red(RED, folder, PORT, f"{folder}/log0")
    cur = common.cursor(PORT)
    cur.execute("CREATE TABLE a (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    fill(0, 2 * BIG); end = 2 * BIG   # the second half never changes
    def fresh():
        """Rows to change. After a DELETE new ones are needed."""
        global low, end
        cur = common.cursor(PORT); cur.execute(f"SELECT COUNT(*) FROM a WHERE id >= {low} AND id < {low + BIG}")
        if int(cur.fetchone()[0]) != BIG: low = end; fill(end, end + BIG); end += BIG
        common.save(PORT)
    def expected(kind, before):
        cur = common.cursor(PORT); cur.execute(f"SELECT SUM(v) FROM a WHERE id >= {low} AND id < {low + BIG}")
        part = int(cur.fetchone()[0])
        return (before[0] - BIG, before[1] - part) if kind.startswith("DELETE") else (before[0], before[1] + BIG)
    took = {}
    for turn in range(READS):
        for kind in KINDS:
            fresh(); before = total(common.cursor(PORT)); after = expected(kind, before)
            readers = [Reader() for _ in range(2)]; statement = Statement(kind, low)
            for r in readers: r.start()
            statement.start(); statement.join()
            for r in readers: r.stop.set()
            for r in readers: r.join()
            if statement.error or any(r.error for r in readers): raise SystemExit(f"FAILED {kind}: {statement.error} {[r.error for r in readers]}")
            took[kind] = statement.took
            answers = [a for r in readers for a in r.answers]; half = sorted({a for a in answers if a not in (before, after)})
            last = total(common.cursor(PORT))
            if last != after: raise SystemExit(f"FAILED {kind}: {last} at the end instead of {after}")
            seen[f"{kind}: answers"] += len(answers); seen[f"{kind}: answers in part"] += sum(a in half for a in answers)
            print(f"READ {kind} | turn {turn} | {statement.took:.1f} s | {len(answers)} answers | {len(half)} different ones in part, first {half[:3]} | before {before}, after {after}", flush=True)
    for turn in range(KILLS):
        for kind in KINDS:
            fresh(); before = total(common.cursor(PORT)); after = expected(kind, before)
            statement = Statement(kind, low); statement.start()
            # From early to late, by the time the statement took above.
            time.sleep(took[kind] * (turn + 1) / (KILLS + 1)); server.kill(); server.wait(); statement.join(); log += 1
            server = common.start_red(RED, folder, PORT, f"{folder}/log{log}")
            now = total(common.cursor(PORT))
            state = "before" if now == before else "after" if now == after else "IN PART"
            if statement.ok and state != "after": state += ", but it was CONFIRMED"; broken += 1
            seen[f"{kind}: kills"] += 1; seen[f"{kind}: kills, kept in part"] += state.startswith("IN PART")
            seen[f"{kind}: kills before the answer"] += not statement.ok
            print(f"KILL {kind} | turn {turn} | confirmed {statement.ok} | {state} | {now}, before {before}, after {after}", flush=True)
    server.terminate(); server.wait(timeout=600)
print("\n| | answers | in part | kills | before the answer | kept in part |\n|---|---:|---:|---:|---:|---:|")
for kind in KINDS:
    print("| " + " | ".join([kind] + [str(seen[f"{kind}: {name}"]) for name in ("answers", "answers in part", "kills", "kills before the answer", "kills, kept in part")]) + " |")
control = sum(seen[f"{kind}: {name}"] for kind in KINDS if "BEGIN" in kind for name in ("answers in part", "kills, kept in part"))
print(f"RESULT {'done' if not control and not broken else f'the control was seen in part {control} times, {broken} confirmed statements lost'}", flush=True)
sys.exit(1 if control or broken else 0)
