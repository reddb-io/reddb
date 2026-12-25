"""walks.py NAME=PROGRAM ...: does a statement that asks for one row look at the rows changed since the last save?

The programs print a line for each walk over 1,000 rows or more in memory (count_rows.py). Made-up data.
Rows: "updated before" were changed once, one by one, before the last save; "never" were not changed at all;
"since" belong to the 100,000 rows that one UPDATE changed after the last save."""
import collections, os, re, shutil, signal, statistics, sys, tempfile, threading, time
from bench_common import cursor, one, save, start_red

ROWS, CHANGED, OLD, N, PORT = 200_000, 100_000, 6_000, 100, 57300
STATES = ["nothing changed", "100,000 changed", "after a kill", "after the next save", "60 s later"]
def say(text): print(text, flush=True)


def clients(work, items, count=8):
    errors = []
    def client(number):
        try:
            cur = cursor(PORT)
            for item in items[number::count]: cur.execute(work(item))
            cur.connection.close()
        except BaseException as error: errors.append(error)
    all_ = [threading.Thread(target=client, args=(n,)) for n in range(count)]
    for x in all_: x.start()
    for x in all_: x.join()
    if errors: raise SystemExit(f"FAILED: {errors[0]}")


class Walks:
    """The walks that the program reported since the last look."""
    def __init__(self, log): self.log, self.at = log, os.path.getsize(log)
    def new(self):
        with open(self.log, "rb") as f: f.seek(self.at); text = f.read()
        self.at += len(text)
        return [(int(n), who.decode()) for n, who in re.findall(rb"WALK (\d+) (\S+)", text)]


def measure(name, program):
    folder = tempfile.mkdtemp(); log = f"{folder}/log"; p = start_red(program, folder, PORT, log); result = {}
    try:
        cur = cursor(PORT)
        for sql in ("CREATE TABLE t (id BIGINT PRIMARY KEY, grp INTEGER, name TEXT, v BIGINT NOT NULL, note TEXT)", "CREATE INDEX by_name ON t (name) USING HASH",
                    "CREATE INDEX by_two ON t (grp, name) USING HASH", "CREATE INDEX by_v ON t (v) USING BTREE", "CREATE KV kvs", "CREATE QUEUE q", "QUEUE GROUP CREATE q g"):
            cur.execute(sql)
        note = "n" * 100
        clients(lambda at: "INSERT INTO t (id, grp, name, v, note) VALUES " + ",".join(f"({i}, {i % 100}, 'name-{i}', {i}, '{note}')" for i in range(at, at + 1000)), range(0, ROWS, 1000))
        clients(lambda i: f"KV PUT kvs.key{i} = 'first{i}'", range(40_000)); clients(lambda i: f"QUEUE PUSH q 'first{i}'", range(2_000))
        save(PORT)
        clients(lambda i: f"UPDATE t SET note = 'before' WHERE id = {i}", range(OLD)); clients(lambda i: f"KV PUT kvs.key{i} = 'second{i}'", range(OLD))
        save(PORT); time.sleep(2)
        used = collections.Counter()
        for turn, state in enumerate(STATES):
            if turn == 1:
                begin = time.monotonic()
                cur.execute(f"UPDATE t SET note = 'since' WHERE id >= {ROWS - CHANGED}")
                clients(lambda i: f"KV PUT kvs.key{i} = 'since{i}'", range(40_000, 40_000 + CHANGED)); clients(lambda i: f"QUEUE PUSH q 'since{i}'", range(30_000))
                say(f"  {name}: changed in {time.monotonic() - begin:.0f} s"); time.sleep(3)
            elif turn == 2:
                os.kill(p.pid, signal.SIGKILL); p.wait(); os.rename(log, log + ".1"); begin = time.monotonic()
                p = start_red(program, folder, PORT, log); cur = cursor(PORT); say(f"  {name}: started again in {time.monotonic() - begin:.1f} s"); time.sleep(3)
            elif turn == 3: save(PORT); time.sleep(2)
            elif turn == 4: time.sleep(60)
            walks = Walks(log); time.sleep(2); quiet = walks.new()
            say(f"  {name}, {state}: {len(quiet)} walks in 2 quiet seconds {collections.Counter(who for _, who in quiet).most_common(3)}")

            def ask(what, make, check=None, around=None):
                """N statements, each for a row of its own."""
                times, found = [], 0; walks.new()
                for number in range(N):
                    sql = make(number)
                    if around: cur.execute("BEGIN")
                    begin = time.perf_counter(); cur.execute(sql); rows = cur.fetchall() if cur.description else []
                    # The statements of a transaction do a part of their work in its COMMIT.
                    if around: cur.execute(around)
                    times.append(time.perf_counter() - begin); found += len(rows)
                if check is not None and found != check * N: raise SystemExit(f"FAILED {what}, {state}: {found} rows for {N} statements")
                looked = walks.new(); result[what, state] = (statistics.median(times) * 1000, max(times) * 1000, sum(n for n, _ in looked) / N)
                say(f"    {what}: {result[what, state][0]:.2f} ms, longest {result[what, state][1]:.1f}, {result[what, state][2]:,.0f} rows looked at {collections.Counter(who for _, who in looked).most_common(2) if looked else ''}")

            for group, first in (("updated before", 0), ("never", 20_000), ("since", ROWS - CHANGED)):
                def ids():
                    at = first + used[group]; used[group] += N
                    return lambda number: at + number
                i, j, k = ids(), ids(), ids()
                ask(f"SELECT by key, {group}", lambda n: f"SELECT v FROM t WHERE id = {i(n)}", 1)
                ask(f"SELECT by key in a transaction, {group}", lambda n: f"SELECT v FROM t WHERE id = {i(n)}", 1, "COMMIT")
                ask(f"SELECT by a text, {group}", lambda n: f"SELECT v FROM t WHERE name = 'name-{i(n)}'", 1)
                ask(f"SELECT by two columns, {group}", lambda n: f"SELECT v FROM t WHERE grp = {i(n) % 100} AND name = 'name-{i(n)}'", 1)
                ask(f"SELECT by a tree, {group}", lambda n: f"SELECT id FROM t WHERE v = {i(n)}", 1)
                ask(f"UPDATE by key, {group}", lambda n: f"UPDATE t SET note = 'measured' WHERE id = {i(n)}")
                ask(f"UPDATE by key in a transaction, {group}", lambda n: f"UPDATE t SET note = 'measured' WHERE id = {j(n)}", None, "COMMIT")
                ask(f"INSERT ON CONFLICT, {group}", lambda n: f"INSERT INTO t (id, grp, name, v, note) VALUES ({k(n)}, {k(n) % 100}, 'name-{k(n)}', {k(n)}, 'x') ON CONFLICT (id) DO UPDATE SET note = 'measured'")
            at = turn * N
            ask("KV PUT, updated before", lambda n: f"KV PUT kvs.key{at + n} = 'measured'")
            ask("KV PUT, never", lambda n: f"KV PUT kvs.key{20_000 + at + n} = 'measured'")
            ask("KV GET", lambda n: f"KV GET kvs.key{at + n}")
            cur.execute(f"QUEUE READ q GROUP g CONSUMER c COUNT {2 * N}")
            names = [c[0] for c in cur.description]; jobs = [str(row[names.index("delivery_id")]) for row in cur.fetchall()]
            if len(jobs) != 2 * N: raise SystemExit(f"FAILED: {len(jobs)} messages read")
            ask("ACK", lambda n: f"QUEUE ACK q WITH delivery_id = '{jobs[n]}'")
            ask("ACK in a transaction", lambda n: f"QUEUE ACK q WITH delivery_id = '{jobs[N + n]}'", None, "COMMIT")
        if one(PORT, "SELECT COUNT(*) FROM t") != ROWS or one(PORT, "SELECT SUM(v) FROM t") != ROWS * (ROWS - 1) // 2: raise SystemExit("FAILED: other rows than before")
        return result
    finally:
        p.kill(); p.wait(); os.makedirs("logs", exist_ok=True)
        for f in (log, log + ".1"):
            if os.path.exists(f): shutil.copy(f, f"logs/{name}-{os.path.basename(f)}")
        shutil.rmtree(folder, ignore_errors=True)


programs, all_ = [a.split("=", 1) for a in sys.argv[1:]], {}
for name, program in programs:
    say(f"== {name}"); all_[name] = measure(name, program)
say("\nMilliseconds, middle of 100 statements / rows in memory looked at by each statement\n")
say("| Statement | Program | " + " | ".join(STATES) + " |\n|---|---|" + "---|" * len(STATES))
for what in dict.fromkeys(w for r in all_.values() for w, _ in r):
    for name, result in all_.items():
        say(f"| {what} | {name} | " + " | ".join(f"{result[what, s][0]:.2f} / {result[what, s][2]:,.0f}" for s in STATES) + " |")
say("END")
