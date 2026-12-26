"""Documents with n = 5 and n = 5.0: does an index find the same rows as a read without one? num.py name=PROGRAM ..."""
import itertools, sys, tempfile, shutil
from bench_common import cursor, save, start_red

PORT = 5530
stored = {}
INDEXES = ["none", "HASH", "BTREE"]
BUILT = ["before the rows", "after the rows"]
STATES = ["new", "saved", "restarted"]
WHERES = ["n = 5", "n = 5.0", "5 = n", "n IN (5)", "n IN (5.0)", "n = 5 AND name = 'x'", "n = 5.0 AND name = 'x'", "n = 9007199254740993", "n = 0", "n = '5'", "n = '5' AND name = 'x'", "n = '5.0'", "n IN ('5')", "n = 5.5", "n = 'five'"]
# key, n as it is written into the document, name
ROWS = [(1, "5", "x"), (2, "5.0", "x"), (3, "5", "y"), (4, "5.0", "y"), (5, "6", "x"), (6, "5.5", "x"), (7, '"5"', "x"),
        (8, "9007199254740993", "x"), (9, "9007199254740992", "x"), (10, "9007199254740992.0", "x"), (11, "0", "x"), (12, "-0.0", "x"), (13, "0.0", "x"),
        (14, "6", "x"), (15, "5", "x"), (16, "10", "x"), (17, None, "x"), (18, None, "x"), (19, None, "x"), (20, '"five"', "x"), (21, "6", "x")]
# The ways to a stored number that INSERT ... DOCUMENT does not have: a value, a calculation, columns, a text.
LATER = ["UPDATE {t} SET n = 5.0 WHERE k = 14", "UPDATE {t} SET n = n * 1.0 WHERE k = 15", "UPDATE {t} SET n = n / 2.0 WHERE k = 16",
         "INSERT INTO {t} (k, n, name) VALUES (17, 5.0, 'x')", "INSERT INTO {t} (k, n, name) VALUES (18, 5, 'x')", "INSERT INTO {t} (k, n, name) VALUES (19, '5', 'x')",
         "UPDATE {t} SET n = '5' WHERE k = 21"]
refused = {}
FORMS = ["SELECT", "COUNT", "UPDATE", "DELETE"]


def fill(cur, table):
    rows = [f'{{"k":{k},"n":{n},"name":"{name}"}}' for k, n, name in ROWS if n is not None] + [f'{{"k":{k},"n":{k},"name":"z{k}"}}' for k in range(1000, 1400)]
    cur.execute(f"INSERT INTO {table} DOCUMENT VALUES " + ", ".join(f"({row})" for row in rows))
    for sql in LATER:
        try: cur.execute(sql.format(t=table))
        except Exception as error: refused[sql] = str(error).strip()[:120]


def asked(cur, table, form, where):
    try:
        if form == "SELECT":
            cur.execute(f"SELECT k FROM {table} WHERE {where}"); return sorted(int(row[0]) for row in cur.fetchall())
        if form == "COUNT":
            cur.execute(f"SELECT COUNT(*) FROM {table} WHERE {where}"); return int(cur.fetchone()[0])
        cur.execute(f"UPDATE {table} SET seen = 1 WHERE {where}" if form == "UPDATE" else f"DELETE FROM {table} WHERE {where}")
        number = cur.rowcount
        if form == "UPDATE": return number
        cur.execute(f"SELECT k FROM {table}"); left = {int(row[0]) for row in cur.fetchall()}
        return number, sorted(k for k, _, _ in ROWS if k not in left)
    except Exception as error:
        return "ERROR " + str(error).strip()[:100]


def measure(name, program):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, PORT, f"{folder}/log"); found = {}
    try:
        cur = cursor(PORT); tables = {}
        # One table for each DELETE, one for everything that keeps the rows.
        for number, (state, index, built) in enumerate(itertools.product(STATES, INDEXES, BUILT)):
            if index == "none" and built != BUILT[0]: continue
            for part in ["kept"] + WHERES:
                table = f"d{number}_{(['kept'] + WHERES).index(part)}"; tables[state, index, built, part] = table
                cur.execute(f"CREATE DOCUMENT {table}")
                make = lambda: index != "none" and cur.execute(f"CREATE INDEX i_{table} ON {table} (n) USING {index}")
                if built == BUILT[0]: make()
                fill(cur, table)
                if built == BUILT[1]: make()
        kept = tables['new', 'none', BUILT[0], 'kept']; stored[name] = []
        for k, _, _ in ROWS:
            cur.execute(f"SELECT n FROM {kept} WHERE k = {k}"); stored[name].append((k, cur.description[0].type_code, repr(cur.fetchall())))
        try: cur.execute(f"SELECT k, n FROM {kept}"); cur.fetchall(); print(f"  {name}: all rows in one answer are read")
        except Exception as error: print(f"  {name}: all rows in one answer: {type(error).__name__} {error}")
        for state in STATES:
            if state == "saved": save(PORT)
            if state == "restarted":
                save(PORT); p.kill(); p.wait(); p = start_red(program, folder, PORT, f"{folder}/log2"); cur = cursor(PORT)
            for (at, index, built, part), table in tables.items():
                if at != state: continue
                for form in FORMS:
                    if (form == "DELETE") != (part != "kept"): continue
                    for where in ([part] if form == "DELETE" else WHERES): found[state, index, built, form, where] = asked(cur, table, form, where)
        return found
    finally:
        p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)


for part in sys.argv[1:]:
    name, program = part.split("=", 1); found = measure(name, program); bad = 0
    print(f"\nPROGRAM {name}"); [print(f"  REFUSED {sql}: {why}") for sql, why in refused.items()]; refused.clear(); print("  STORED", stored[name])
    for form, where in itertools.product(FORMS, WHERES):
        plain = {state: found[state, "none", BUILT[0], form, where] for state in STATES}
        first = plain["new"]
        print(f"  {form:7} {where:28} without an index: {first}" + ("" if all(v == first for v in plain.values()) else f"  CHANGES WITH THE STATE {plain}"))
        other = {}
        for state, index, built in itertools.product(STATES, INDEXES[1:], BUILT):
            value = found[state, index, built, form, where]
            if value != plain[state]: bad += 1; other.setdefault(repr(value), []).append(f"{index} {built.split()[0]} {state}")
        for value, cases in other.items(): print(f"      OTHER ROWS {value}: {'all 12' if len(cases) == 12 else ', '.join(cases)}")
    print(f"ANSWERS {name}: {len(found)} asked, {bad} differ from the read without an index", flush=True)
print("END")
