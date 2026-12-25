"""B-1184: what does a lookup by key cost? key.py NAME=PROGRAM ... , in the given order. Made-up data, one client.

Documents and tables with 200,000 rows, `code` is a number and `name` a text, both different in every row. The programs run
in the order given (new main main new), so a slow minute of the machine doesn't hit one of them only."""
import collections, random, shutil, statistics, sys, tempfile, time
import psycopg
from bench_common import cursor, save, start_red

ROWS, PORT, ASKED, ROUNDS = 200_000, 57500, 3000, 5
def say(text): print(text, flush=True)
KINDS = [("documents", "HASH"), ("documents", "BTREE"), ("table", "HASH"), ("table", "BTREE")]


def measure(name, program):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, PORT, f"{folder}/log"); result = {}
    try:
        cur = cursor(PORT)
        for number, (kind, method) in enumerate(KINDS):
            table = f"t{number}"
            cur.execute(f"CREATE TABLE {table} (code BIGINT, name TEXT, v BIGINT)" if kind == "table" else f"CREATE DOCUMENT {table}")
            for at in range(0, ROWS, 1000):
                if kind == "table": cur.execute(f"INSERT INTO {table} (code, name, v) VALUES " + ",".join(f"({i * 7}, 'name-{i}', 1)" for i in range(at, at + 1000)))
                else: cur.execute(f"INSERT INTO {table} DOCUMENT VALUES " + ",".join(f'({{"code":{i * 7},"name":"name-{i}","v":1}})' for i in range(at, at + 1000)))
            cur.execute(f"CREATE INDEX c{number} ON {table} (code) USING {method}"); cur.execute(f"CREATE INDEX n{number} ON {table} (name) USING {method}")
        con = psycopg.connect(host="127.0.0.1", port=PORT, user="reddb", dbname="reddb", autocommit=True); three = con.cursor()
        for state in ("new", "saved"):
            if state == "saved": save(PORT); time.sleep(3)
            for number, (kind, method) in enumerate(KINDS):
                t = f"t{number}"
                cases = {
                    "number": lambda i: cur.execute(f"SELECT v FROM {t} WHERE code = {i * 7}"),
                    "text": lambda i: cur.execute(f"SELECT v FROM {t} WHERE name = 'name-{i}'"),
                    "number, prepared": lambda i: three.execute(f"SELECT v FROM {t} WHERE code = %s", (i * 7,), prepare=True),
                    "text, prepared": lambda i: three.execute(f"SELECT v FROM {t} WHERE name = %s", (f"name-{i}",), prepare=True),
                    "10 numbers": lambda i: cur.execute(f"SELECT v FROM {t} WHERE code IN ({','.join(str((i + k) % ROWS * 7) for k in range(10))})"),
                    "number that is not there": lambda i: cur.execute(f"SELECT v FROM {t} WHERE code = {i * 7 + 1}"),
                    "UPDATE by number": lambda i: cur.execute(f"UPDATE {t} SET v = 2 WHERE code = {i * 7}"),
                }
                for case, ask in cases.items():
                    source = random.Random(7); asked = 60 if "not there" in case else ASKED; times = []
                    for i in range(min(asked, 200)): ask(source.randrange(ROWS))
                    for _ in range(ROUNDS):
                        begin = time.perf_counter()
                        for _ in range(asked // ROUNDS): ask(source.randrange(ROWS))
                        times.append((time.perf_counter() - begin) / (asked // ROUNDS) * 1e6)
                    result[state, kind, method, case] = statistics.median(times)
        con.close()
    finally: p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)
    say(f"  {name}: done"); return result


def main():
    runs = [argument.split("=", 1) for argument in sys.argv[1:]]; found = collections.defaultdict(lambda: collections.defaultdict(list))
    for name, program in runs:
        for key, value in measure(name, program).items(): found[key][name].append(value)
    say(f"{'microseconds for one statement, median of ' + str(ROUNDS) + ' rounds':62} {'main':>18} {'new':>18}  change")
    for key, by in found.items():
        old, new = by["main"], by["new"]; change = (statistics.mean(new) / statistics.mean(old) - 1) * 100
        say(f"{', '.join(key):62} {'/'.join(f'{x:.0f}' for x in old):>18} {'/'.join(f'{x:.0f}' for x in new):>18}  {change:+.0f}%")
    say("END")


main()
