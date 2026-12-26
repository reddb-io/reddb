"""B-1167: reads without an index, also inside BEGIN. begin.py main=PROGRAM new=PROGRAM

Six pairs. In each pair both servers start new, get the same 200,000 rows and answer the same statements in turns, so a slow
moment of the machine hits both. The one that starts and answers first changes from pair to pair."""
import collections, shutil, statistics, sys, tempfile, time
from bench_common import cursor, save, start_red

ROWS, PAIRS, TURNS = 200_000, 6, 25
def say(text): print(text, flush=True)
CASES = {
    "b alone (text)": (False, lambda i: f"name = 'name-{i}'"),
    "a AND b (text)": (False, lambda i: f"grp = {i % 100} AND name = 'name-{i}'"),
    "a AND b (number)": (False, lambda i: f"grp = {i % 100} AND code = {i * 7}"),
    "in BEGIN, b alone (text)": (True, lambda i: f"name = 'name-{i}'"),
    "in BEGIN, a AND b (text)": (True, lambda i: f"grp = {i % 100} AND name = 'name-{i}'"),
    "in BEGIN, a AND b (number)": (True, lambda i: f"grp = {i % 100} AND code = {i * 7}"),
}


def begin(program, port):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, port, f"{folder}/log"); cur = cursor(port)
    cur.execute("CREATE TABLE t (id BIGINT, grp INTEGER, name TEXT, code BIGINT, v BIGINT, note TEXT)")
    for at in range(0, ROWS, 1000):
        cur.execute("INSERT INTO t (id, grp, name, code, v, note) VALUES " + ",".join(f"({i}, {i % 100}, 'name-{i}', {i * 7}, 1, 'note-{i}')" for i in range(at, at + 1000)))
    save(port); return folder, p, cur


programs = [argument.split("=", 1) for argument in sys.argv[1:]]; every = collections.defaultdict(list)
for pair in range(PAIRS):
    order = programs if pair % 2 == 0 else programs[::-1]
    servers = {name: begin(program, 57700 + 10 * at) for at, (name, program) in enumerate(order)}; time.sleep(3)
    for case, (transaction, where) in CASES.items():
        times = {name: [] for name in servers}
        for turn in range(TURNS + 2):
            i = 1000 + (pair * 40 + turn) * 800 % (ROWS - 1000)
            for name in (servers if turn % 2 == 0 else list(servers)[::-1]):
                cur = servers[name][2]
                if transaction: cur.execute("BEGIN")
                start = time.perf_counter(); cur.execute("SELECT v FROM t WHERE " + where(i)); rows = cur.fetchall(); took = time.perf_counter() - start
                if transaction: cur.execute("COMMIT")
                if len(rows) != 1: raise SystemExit(f"FAILED {name}: {case} has {len(rows)} rows")
                if turn >= 2: times[name].append(took * 1000)
        old, new = (statistics.median(times[name]) for name in ("main", "new")); every[case].append(new / old - 1)
        say(f"pair {pair + 1}, {order[0][0]} first: {case:28} main {old:7.1f} ms   new {new:7.1f} ms   {(new / old - 1) * 100:+5.1f}%")
    for folder, p, _ in servers.values(): p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)
say("")
for case, changes in every.items(): say(f"RESULT {case:28} median {statistics.median(changes) * 100:+5.1f}%   from {min(changes) * 100:+5.1f}% to {max(changes) * 100:+5.1f}%")
say("END")
