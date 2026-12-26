"""two.py NAME=PROGRAM ...: how long does WHERE a = .. AND b = .. take, for every kind of index? Made-up data.

One table per set of indexes, 200,000 rows each: `grp` has 100 values (2,000 rows each), `name` (text) and `code` (number) are
different in every row, `note` has no index. The statement always finds exactly one row. Programs that were built with
count_rows.py also report the rows that a walk looked at."""
import collections, os, re, shutil, statistics, sys, tempfile, threading, time
from bench_common import cursor, save, start_red

ROWS, PORT = int(os.environ.get("TWO_ROWS", 200_000)), 57400
def say(text): print(text, flush=True)

SETS = {
    "no index": [],
    "HASH (grp, X)": [("grp, X", "HASH")],
    "BTREE (grp, X)": [("grp, X", "BTREE")],
    "BTREE (X, grp)": [("X, grp", "BTREE")],
    "HASH (X)": [("X", "HASH")],
    "BTREE (X)": [("X", "BTREE")],
    "HASH (grp)": [("grp", "HASH")],
    "BTREE (grp)": [("grp", "BTREE")],
    "HASH (grp), HASH (X)": [("grp", "HASH"), ("X", "HASH")],
    "BTREE (grp), BTREE (X)": [("grp", "BTREE"), ("X", "BTREE")],
    "HASH (grp), BTREE (X)": [("grp", "HASH"), ("X", "BTREE")],
    "HASH (grp, X), HASH (X)": [("grp, X", "HASH"), ("X", "HASH")],
    "BTREE (id), HASH (X)": [("id", "BTREE"), ("X", "HASH")],
}
TABLES = [(kind, x, name) for kind, x in (("table", "name"), ("table", "code"), ("documents", "name"), ("documents", "code")) for name in SETS
          if kind == "table" or name in ("no index", "HASH (X)", "BTREE (X)", "HASH (grp), HASH (X)", "BTREE (grp), BTREE (X)")]


def load(table, kind):
    errors = []
    def client(number):
        try:
            cur = cursor(PORT)
            for at in range(number * 1000, ROWS, 8000):
                if kind == "table":
                    cur.execute(f"INSERT INTO {table} (id, grp, name, code, v, note) VALUES " + ",".join(f"({i}, {i % 100}, 'name-{i}', {i * 7}, 1, 'note-{i}')" for i in range(at, min(at + 1000, ROWS))))
                else:
                    cur.execute(f"INSERT INTO {table} DOCUMENT VALUES " + ",".join(f"""({{"id":{i},"grp":{i % 100},"name":"name-{i}","code":{i * 7},"v":1,"note":"note-{i}"}})""" for i in range(at, min(at + 1000, ROWS))))
            cur.connection.close()
        except BaseException as error: errors.append(error)
    all_ = [threading.Thread(target=client, args=(n,)) for n in range(8)]
    for x in all_: x.start()
    for x in all_: x.join()
    if errors: raise SystemExit(f"FAILED load of {table}: {errors[0]}")


def measure(name, program):
    folder = tempfile.mkdtemp(); log = f"{folder}/log"; p = start_red(program, folder, PORT, log); result = {}
    try:
        cur = cursor(PORT); begin = time.monotonic()
        for number, (kind, x, indexes) in enumerate(TABLES):
            table = f"t{number}"
            cur.execute(f"CREATE TABLE {table} (id BIGINT, grp INTEGER, name TEXT, code BIGINT, v BIGINT, note TEXT)" if kind == "table" else f"CREATE DOCUMENT {table}")
            load(table, kind)
            for at, (columns, method) in enumerate(SETS[indexes]):
                try: cur.execute(f"CREATE INDEX i{number}_{at} ON {table} ({columns.replace('X', x)}) USING {method}")
                except Exception as error: say(f"  {name}: no {method} ({columns}) for {kind}: {str(error)[:120]}")
        say(f"  {name}: {len(TABLES)} tables loaded in {time.monotonic() - begin:.0f} s, saved in {save(PORT):.0f} s"); time.sleep(5)
        end = os.path.getsize(log)
        for number, (kind, x, indexes) in enumerate(TABLES):
            table = f"t{number}"; rows = iter(range(1000, ROWS, 7))
            wheres = {
                "a AND b": lambda i, value: f"grp = {i % 100} AND {x} = {value}",
                "b AND a": lambda i, value: f"{x} = {value} AND grp = {i % 100}",
                "a AND b AND c": lambda i, value: f"grp = {i % 100} AND {x} = {value} AND note = 'note-{i}'",
                "c AND a AND b": lambda i, value: f"note = 'note-{i}' AND grp = {i % 100} AND {x} = {value}",
                "range AND b": lambda i, value: f"id >= {i - 500} AND id < {i + 4000} AND {x} = {value}",
                "b alone": lambda i, value: f"{x} = {value}",
            }
            forms = [(where, "SELECT", f"SELECT v FROM {table} WHERE ") for where in wheres]
            forms += [("a AND b", "SELECT .. LIMIT 1", f"SELECT v FROM {table} WHERE "), ("a AND b", "SELECT in BEGIN", f"SELECT v FROM {table} WHERE "), ("a AND b", "COUNT(*)", f"SELECT COUNT(*) FROM {table} WHERE "),
                      ("a AND b", "UPDATE", f"UPDATE {table} SET v = 2 WHERE "), ("a AND b", "DELETE", f"DELETE FROM {table} WHERE ")]
            for where, form, start in forms:
                times = []
                while len(times) < 3 or (len(times) < 30 and sum(times) < 0.5):
                    i = next(rows); sql = start + wheres[where](i, f"'name-{i}'" if x == "name" else i * 7) + (" LIMIT 1" if "LIMIT" in form else "")
                    if "BEGIN" in form: cur.execute("BEGIN")
                    begin = time.perf_counter(); cur.execute(sql); found = cur.fetchall() if cur.description else cur.rowcount; times.append(time.perf_counter() - begin)
                    if "BEGIN" in form: cur.execute("COMMIT")
                    good = found == 1 if isinstance(found, int) else len(found) == 1 and (form != "COUNT(*)" or int(found[0][0]) == 1)
                    if not good: raise SystemExit(f"FAILED {name}: {sql} answered {found}")
                with open(log, "rb") as f: f.seek(end); text = f.read()
                end += len(text); looked = sum(int(n) for n in re.findall(rb"WALK (\d+)", text)) / len(times)
                result[(kind, x, indexes), (form, where)] = (statistics.median(times) * 1000, looked)
            line = ", ".join(f"{form} {where} {result[(kind, x, indexes), (form, where)][0]:.2f}" for where, form, _ in forms)
            say(f"  {name} | {kind} {x} | {indexes} | {line}")
        return result
    finally:
        p.kill(); p.wait(); os.makedirs("logs", exist_ok=True); shutil.copy(log, f"logs/{name}.txt"); shutil.rmtree(folder, ignore_errors=True)


programs = [part.split("=", 1) for part in sys.argv[1:]]
results = {name: measure(name, program) for name, program in programs}
forms = list(dict.fromkeys(form for one_ in results.values() for _, form in one_))
for table in TABLES:
    say(f"\nTABLE {table[0]}, b = {table[1]}, {table[2]}: ms (rows looked at)")
    say("| | " + " | ".join(name for name in results) + " |"); say("|---" * (len(results) + 1) + "|")
    for form in forms:
        cells = []
        for one_ in results.values():
            ms, looked = one_[table, form]; cells.append(f"{ms:.2f}" + (f" ({looked:,.0f})" if looked else ""))
        say(f"| {form[0]}, {form[1]} | " + " | ".join(cells) + " |")
say("END")
