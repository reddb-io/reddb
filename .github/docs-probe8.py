#!/usr/bin/env python3
"""Joined views inside IN and NOT IN: rows, DELETE, UPDATE. docs-probe5.py <red>"""
import importlib.util, pathlib, sys, tempfile
spec = importlib.util.spec_from_file_location("c", "scripts/check-release-behaviour.py")
c = importlib.util.module_from_spec(spec); spec.loader.exec_module(c)
c.BINARY, c.ROOT = str(pathlib.Path(sys.argv[1]).resolve()), tempfile.mkdtemp()

SETUP = [
    "CREATE TABLE base (o_id INT, n INT)",
    "INSERT INTO base (o_id, n) VALUES (7,1),(8,2),(9,3),(10,3)",
    "CREATE TABLE s (id INT, w INT)",
    "INSERT INTO s (id, w) VALUES (1,7),(2,9),(3,11)",
    "CREATE VIEW plain_v AS SELECT o_id, n FROM base WHERE o_id IN (7, 9)",
    "CREATE VIEW join_v AS SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id",
    "CREATE VIEW join_as AS SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id",
    "CREATE VIEW group_v AS SELECT n, COUNT(*) AS many FROM base WHERE o_id IN (7, 9) GROUP BY n",
    "CREATE VIEW sub_v AS SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id WHERE b.n IN (SELECT id FROM s)",
    "CREATE MATERIALIZED VIEW stored_v AS SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id",
    "CREATE MATERIALIZED VIEW stored_as AS SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id",
    "CREATE MATERIALIZED VIEW stored_star AS SELECT * FROM base b JOIN s ON s.w = b.o_id",
    "REFRESH MATERIALIZED VIEW stored_v", "REFRESH MATERIALIZED VIEW stored_as", "REFRESH MATERIALIZED VIEW stored_star",
]

SOURCES = ["stored_v", "stored_as", "stored_star"]
# The condition, and the rows of 1, 2, 3 that it accepts. T is the target, V the view.
CASES = {
    "orphans, LEFT JOIN IS NULL": ("id IN (SELECT s.id FROM s LEFT JOIN V y ON s.id = y.n WHERE y.n IS NULL)", ["2"]),
    "NOT (id IN ...)": ("NOT (id IN (SELECT y.n FROM s JOIN V y ON s.id = y.n))", ["2"]),
    "NOT IN": ("id NOT IN (SELECT y.n FROM s JOIN V y ON s.id = y.n)", ["2"]),
    "NOT IN, UNION": ("id NOT IN (SELECT y.n FROM s JOIN V y ON s.id = y.n UNION SELECT id FROM s WHERE id = 1)", ["2"]),
    "NOT IN, COALESCE": ("id NOT IN (SELECT COALESCE(y.n, 0) FROM s LEFT JOIN V y ON s.id = y.n)", ["2"]),
    "NOT EXISTS": ("NOT EXISTS (SELECT 1 FROM s JOIN V y ON s.id = y.n WHERE s.id = T.id)", ["2"]),
    "COUNT = 0": ("(SELECT COUNT(*) FROM s JOIN V y ON s.id = y.n) = 0", []),
}
ALL = ["1", "2", "3"]
server = c.Server()
for text in SETUP:
    server.sql(text)

def ids(text):
    try:
        rows = server.sql(text, quiet=True)
    except Exception as error:
        return f"refused: {str(error)[:100]}"
    return sorted(str(next(iter(row.values()))).split(".")[0] for row in rows)

def change(text):
    try:
        server.sql(text, quiet=True)
    except Exception as error:
        return f"refused: {str(error)[:100]}"

number, lost = 0, 0
def check_all(title):
    global number, lost
    print(f"@@ {title}", flush=True)
    for source in SOURCES:
        for name, (condition, accepted) in CASES.items():
            number += 1
            table = f"t{number}"
            condition = condition.replace(" V ", f" {source} ").replace("T.id", f"{table}.id")
            change(f"CREATE TABLE {table} (id INT, mark INT)")
            change(f"INSERT INTO {table} (id, mark) VALUES (1,0),(2,0),(3,0)")
            kept = [i for i in ALL if i not in accepted]
            answers = {"SELECT": (ids(f"SELECT id FROM {table} WHERE {condition}"), accepted)}
            error = change(f"UPDATE {table} SET mark = 1 WHERE {condition}")
            answers["UPDATE"] = (error or ids(f"SELECT id FROM {table} WHERE mark = 1"), accepted)
            error = change(f"DELETE FROM {table} WHERE {condition}")
            answers["DELETE"] = (error or ids(f"SELECT id FROM {table}"), kept)
            for what, (got, expected) in answers.items():
                if got == expected: word = "right"
                elif isinstance(got, str): word = "refused"
                elif what == "DELETE" and set(expected) - set(got): word = "ROWS LOST"; lost += 1
                elif what == "UPDATE" and set(got) - set(expected): word = "TOO MANY"; lost += 1
                else: word = "WRONG"
                print(f"{source:8} {name:27} {what:7} {word:10} {got if word != 'right' else ''}" + (f"  expected {expected}" if word not in ("right", "refused") else ""), flush=True)
    for source in SOURCES:
        for text in (f"SELECT * FROM {source}", f"SELECT n FROM {source}", f'SELECT "b.n" FROM {source}', f"SELECT b.n FROM {source}",
                     f"SELECT y.n FROM {source} y", f"SELECT s.id, y.n FROM s JOIN {source} y ON s.id = y.n",
                     f"SELECT id FROM s WHERE id NOT IN (SELECT COALESCE(n, 0) FROM {source})"):
            try: print("  ", text, "=>", server.sql(text, quiet=True), flush=True)
            except Exception as error: print("  ", text, "=> refused:", str(error)[:140], flush=True)

check_all("this version")
if len(sys.argv) > 2:
    server.restart(binary=str(pathlib.Path(sys.argv[2]).resolve()))
    check_all("the same folder, opened by " + sys.argv[2])
    for name in SOURCES: print(change(f"REFRESH MATERIALIZED VIEW {name}") or f"refreshed {name}")
    check_all("and after REFRESH")
server.stop()
