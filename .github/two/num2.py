"""B-1184: numbers and texts in one field. Every statement must answer the same with and without an index. num2.py name=PROGRAM ..."""
import itertools, sys, tempfile, shutil
from bench_common import cursor, save, start_red

PORT = 5530
KINDS = ["documents", "TEXT column", "documents, 3000 more"]
INDEXES = ["none", "HASH", "BTREE"]
STATES = ["new", "saved", "restarted"]
VALUES = ["5", '"5"', "6", '"6"', "5.5", '"5.5"', "7", '"7"', '"five"', '"05"', '" 5"', '"5.0"', "-3", '"-3"', "0", '"0"', "null", "true", '"true"', '""',
          "9007199254740993", '"9007199254740993"', "18446744073709551615", '"18446744073709551615"']
WHERES = ["n = 5", "n = '5'", "n = 5.5", "n = '5.5'", "n = -3", "n = 0", "n = 9007199254740993", "n = 18446744073709551615", "n <> 5", "n <> '5'",
          "n IN (5, 6)", "n IN ('5', '6')", "n IN (5, '6')", "n NOT IN (5, 6)", "n = 5 OR n = 6", "n = 5 OR nr = 3",
          "n > 4", "n >= 5", "n < 6", "n <= 5", "n > '4'", "n < '6'", "n BETWEEN 5 AND 6", "n BETWEEN '5' AND '6'", "n > 4 AND n < 7", "n >= 5 AND n <= 5",
          "n = 5 AND nr = 2", "nr = 2 AND n = 5", "n = '5' AND name = 'x'", "n IN (5, 6) AND name = 'x'", "n > 4 AND name = 'x'", "n IS NULL", "n IS NOT NULL", "n = true", "n LIKE '5%'"]
READS = {
    "order": "SELECT nr FROM {t} ORDER BY n LIMIT 6", "order down": "SELECT nr FROM {t} ORDER BY n DESC LIMIT 6", "order, range": "SELECT nr FROM {t} WHERE n > 4 ORDER BY n LIMIT 4",
    "min max": "SELECT MIN(n), MAX(n) FROM {t}", "distinct": "SELECT COUNT(DISTINCT n) FROM {t}", "group": "SELECT COUNT(*) FROM {t} WHERE n = 5 GROUP BY n",
    "join, field right": "SELECT a.id, b.nr FROM side a JOIN {t} b ON a.w = b.n", "join, field left": "SELECT a.id, b.nr FROM {t} b JOIN side a ON b.n = a.w",
    "join, text right": "SELECT a.id, b.nr FROM side a JOIN {t} b ON a.s = b.n", "left join": "SELECT a.id, b.nr FROM side a LEFT JOIN {t} b ON b.n = a.w",
    "in, subquery": "SELECT nr FROM {t} WHERE n IN (SELECT w FROM side)", "exists": "SELECT a.id FROM side a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.n = a.w)",
}
MANY = 3000


def make(cur, table, kind, index):
    def add():
        if index != "none": cur.execute(f"CREATE INDEX i_{table} ON {table} (n) USING {index}")
    if kind == "TEXT column":
        cur.execute(f"CREATE TABLE {table} (nr BIGINT, n TEXT, name TEXT, seen BIGINT)"); add()
        rows = [(k, value.strip('"') if value != "null" else None) for k, value in enumerate(VALUES)]
        cur.execute(f"INSERT INTO {table} (nr, n, name) VALUES " + ", ".join(f"({k}, " + ("NULL" if value is None else f"'{value}'") + f", '{'xy'[k % 2]}')" for k, value in rows))
        return
    cur.execute(f"CREATE DOCUMENT {table}"); add()
    rows = [f'{{"nr":{k},"n":{value},"name":"{"xy"[k % 2]}"}}' for k, value in enumerate(VALUES)]
    if "more" in kind: rows += [f'{{"nr":{k},"n":{k if k % 2 else chr(34) + str(k) + chr(34)},"name":"z"}}' for k in range(1000, 1000 + MANY)]
    for at in range(0, len(rows), 500): cur.execute(f"INSERT INTO {table} DOCUMENT VALUES " + ", ".join(f"({row})" for row in rows[at:at + 500]))


def rows_of(cur, sql, ordered=False):
    try:
        cur.execute(sql); rows = [tuple(str(value) for value in row) for row in cur.fetchall()]
    except Exception as error: return "ERROR " + str(error).strip()[:90]
    rows = rows if ordered else sorted(rows, key=lambda row: [(len(value), value) for value in row])
    return f"{len(rows)}: " + " ".join("/".join(row) for row in rows[:40]) + (" ..." if len(rows) > 40 else "")


def changed(cur, sql):
    try: cur.execute(sql); return str(cur.rowcount)
    except Exception as error: return "ERROR " + str(error).strip()[:90]


def ask(cur, table, found, key):
    for where in WHERES:
        found[(*key, f"SELECT {where}")] = rows_of(cur, f"SELECT nr FROM {table} WHERE {where}")
        found[(*key, f"COUNT {where}")] = rows_of(cur, f"SELECT COUNT(*) FROM {table} WHERE {where}")
        found[(*key, f"UPDATE {where}")] = changed(cur, f"UPDATE {table} SET seen = 1 WHERE {where}")
        cur.execute("BEGIN"); found[(*key, f"DELETE in BEGIN {where}")] = changed(cur, f"DELETE FROM {table} WHERE {where}"); cur.execute("ROLLBACK")
    for name, sql in READS.items(): found[(*key, name)] = rows_of(cur, sql.format(t=table), name.startswith("order"))


def measure(program):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, PORT, f"{folder}/log"); found = {}
    try:
        cur = cursor(PORT); cur.execute("CREATE TABLE side (id BIGINT, w BIGINT, s TEXT)"); cur.execute("INSERT INTO side (id, w, s) VALUES (1, 5, '5'), (2, 6, '6'), (3, 8, '8')")
        tables = {(kind, index): f"t{number}" for number, (kind, index) in enumerate(itertools.product(KINDS, INDEXES))}
        for (kind, index), table in tables.items(): make(cur, table, kind, index)
        # DELETE outside a transaction, one table for each condition.
        gone = {}
        for number, (index, where) in enumerate(itertools.product(INDEXES, WHERES[:28])):
            gone[index, where] = f"g{number}"; make(cur, f"g{number}", KINDS[0], index)
        for state in STATES:
            if state != "new": save(PORT)
            if state == "restarted": p.kill(); p.wait(); p = start_red(program, folder, PORT, f"{folder}/log2"); cur = cursor(PORT)
            for (kind, index), table in tables.items(): ask(cur, table, found, (kind, state, index))
        for (index, where), table in gone.items():
            number = changed(cur, f"DELETE FROM {table} WHERE {where}"); found[KINDS[0], "restarted", index, f"DELETE {where}"] = number + ", left " + rows_of(cur, f"SELECT nr FROM {table}")
        unique = {}
        for index in INDEXES[1:]:
            table = f"u{INDEXES.index(index)}"; cur.execute(f"CREATE DOCUMENT {table}"); unique[index, "index"] = changed(cur, f"CREATE UNIQUE INDEX i_{table} ON {table} (n) USING {index}")
            for value in ["5", '"5"', "5", '"5"', "5.0", '"6"', "6"]: unique[index, len(unique), value] = changed(cur, f'INSERT INTO {table} DOCUMENT VALUES ({{"n":{value}}})')
        return found, unique
    finally:
        p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)


for part in sys.argv[1:]:
    name, program = part.split("=", 1); found, unique = measure(program); bad = 0
    print(f"\nPROGRAM {name}\n  VALUES " + ", ".join(f"{k}: {value}" for k, value in enumerate(VALUES)))
    print("  UNIQUE " + "; ".join(f"{key[0]} {key[-1]} -> {value}" for key, value in unique.items()))
    for kind in KINDS:
        print(f" KIND {kind}")
        for form in dict.fromkeys(key[3] for key in found if key[0] == kind):
            plain = {state: found[kind, state, "none", form] for state in STATES if (kind, state, "none", form) in found}; other = {}
            for (state, right), index in itertools.product(plain.items(), INDEXES[1:]):
                value = found[kind, state, index, form]
                if value != right: bad += 1; other.setdefault(value, []).append(f"{index} {state}")
            if len(set(plain.values())) > 1: print(f"  STATE CHANGES THE ANSWER WITHOUT AN INDEX {form}: {plain}")
            if other: print(f"  {form} | without: {list(plain.values())[0][:230]}")
            for value, cases in other.items(): print(f"      OTHER {value[:230]} | {'all' if len(cases) == 2 * len(plain) else ', '.join(cases)}")
            if not other and kind == KINDS[0] and form.startswith("SELECT"): print(f"  same: {form} | {list(plain.values())[0][:150]}")
    print(f"ANSWERS {name}: {len(found)} asked, {bad} differ from the read without an index", flush=True)
print("END")
