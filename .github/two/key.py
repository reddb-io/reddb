"""B-1184: what does a lookup by key cost? key.py main=PROGRAM new=PROGRAM   Made-up data, one client.

Six pairs. In each pair both servers start new, get the same rows (200,000 in each table; `code` is a number and `name` a text,
both different in every row) and answer the same statements in turns of 100, so a slow moment hits both."""
import collections, random, shutil, statistics, sys, tempfile, time
import psycopg
from bench_common import cursor, save, start_red

import os
AGAIN = os.environ.get("AGAIN") == "1"  # start each server a second time before it is asked
ROWS, PAIRS, TURNS, EACH = 200_000, 6, 12, 100
def say(text): print(text, flush=True)
KINDS = [("documents", "HASH"), ("documents", "BTREE"), ("table", "HASH"), ("table", "BTREE")]


def cases(t, cur, three):
    return {
        "number": lambda i: cur.execute(f"SELECT v FROM {t} WHERE code = {i * 7}"),
        "text": lambda i: cur.execute(f"SELECT v FROM {t} WHERE name = 'name-{i}'"),
        "number, prepared": lambda i: three.execute(f"SELECT v FROM {t} WHERE code = %s", (i * 7,), prepare=True),
        "text, prepared": lambda i: three.execute(f"SELECT v FROM {t} WHERE name = %s", (f"name-{i}",), prepare=True),
        "10 numbers": lambda i: cur.execute(f"SELECT v FROM {t} WHERE code IN ({','.join(str((i + k) % ROWS * 7) for k in range(10))})"),
        "UPDATE by number": lambda i: cur.execute(f"UPDATE {t} SET v = 2 WHERE code = {i * 7}"),
    }


def start(program, port):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, port, f"{folder}/log"); cur = cursor(port)
    for number, (kind, method) in enumerate(KINDS):
        table = f"t{number}"
        cur.execute(f"CREATE TABLE {table} (code BIGINT, name TEXT, v BIGINT)" if kind == "table" else f"CREATE DOCUMENT {table}")
        for at in range(0, ROWS, 1000):
            if kind == "table": cur.execute(f"INSERT INTO {table} (code, name, v) VALUES " + ",".join(f"({i * 7}, 'name-{i}', 1)" for i in range(at, at + 1000)))
            else: cur.execute(f"INSERT INTO {table} DOCUMENT VALUES " + ",".join(f'({{"code":{i * 7},"name":"name-{i}","v":1}})' for i in range(at, at + 1000)))
        cur.execute(f"CREATE INDEX c{number} ON {table} (code) USING {method}"); cur.execute(f"CREATE INDEX n{number} ON {table} (name) USING {method}")
    save(port)
    if AGAIN: p.terminate(); p.wait(); p = start_red(program, folder, port, f"{folder}/log"); cur = cursor(port)
    con = psycopg.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb", autocommit=True)
    return folder, p, cur, con.cursor()


programs = [argument.split("=", 1) for argument in sys.argv[1:]]; every = collections.defaultdict(list); level = collections.defaultdict(list)
for pair in range(PAIRS):
    order = programs if pair % 2 == 0 else programs[::-1]
    servers = {name: start(program, 57500 + 10 * at) for at, (name, program) in enumerate(order)}; time.sleep(3)
    for number, (kind, method) in enumerate(KINDS):
        asks = {name: cases(f"t{number}", cur, three) for name, (_, _, cur, three) in servers.items()}
        for case in asks["main"]:
            source = random.Random(pair); times = {name: [] for name in servers}
            for turn in range(TURNS + 2):
                keys = [source.randrange(ROWS) for _ in range(EACH)]
                for name in (servers if turn % 2 == 0 else list(servers)[::-1]):
                    ask = asks[name][case]; begin = time.perf_counter()
                    for i in keys: ask(i)
                    if turn >= 2: times[name].append((time.perf_counter() - begin) / EACH * 1e6)
            old, new = (statistics.median(times[name]) for name in ("main", "new")); every[kind, method, case].append(new / old - 1); level[kind, method, case].append((old, new))
    for folder, p, _, _ in servers.values(): p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)
    say(f"  pair {pair + 1} done, {order[0][0]} first")
say(f"microseconds for one statement: median of six pairs{', each server started a second time after the load' if AGAIN else ''}")
for key, changes in every.items():
    old, new = (statistics.median(pair[at] for pair in level[key]) for at in (0, 1))
    say(f"RESULT {', '.join(key):40} main {old:6.1f}   new {new:6.1f}   {statistics.median(changes) * 100:+5.1f}%   from {min(changes) * 100:+5.1f}% to {max(changes) * 100:+5.1f}%")
for kind in ("documents", "table"): say(f"MEAN {kind}: {statistics.mean(statistics.median(v) for k, v in every.items() if k[0] == kind) * 100:+.1f}%")
say("END")
