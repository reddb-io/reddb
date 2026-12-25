"""Which SQLSTATE does the PostgreSQL port answer for a broken rule?
usage: codes.py <red | postgres> <name>   (postgres: PGHOST and so on)"""
import os, subprocess, sys, tempfile, time
import psycopg

RED, ARM = sys.argv[1], sys.argv[2]
REAL = RED == "postgres"
PG, HTTP = 55432, 55000

def connect():
    if REAL: return psycopg.connect("", autocommit=True)
    return psycopg.connect(host="127.0.0.1", port=PG, user="reddb", dbname="reddb", autocommit=True)

def say(connection, sql, way="simple"):
    try:
        with connection.cursor() as cur:
            if way == "copy":
                command, data = sql.split("|")
                with cur.copy(command) as copy: copy.write(data)
            else: cur.execute(sql, prepare=way == "prepared")
            return "no error", f"{cur.rowcount} rows"
    except psycopg.Error as e: return e.sqlstate or "none", str(e).split("\n")[0][:170]

if not REAL:
    folder = tempfile.mkdtemp()
    log = open(os.environ["RUNNER_TEMP"] + f"/codes-{ARM}.log", "ab")
    p = subprocess.Popen([os.path.abspath(RED), "server", "--path", f"{folder}/data.rdb", "--pg-bind", f"127.0.0.1:{PG}", "--http-bind", f"127.0.0.1:{HTTP}", "--no-log-file"], stdout=log, stderr=log)
    for _ in range(300):
        try: connect().close(); break
        except psycopg.Error: time.sleep(0.1)
one, two = connect(), connect()

def index(name, table, method):
    if REAL: return f"CREATE UNIQUE INDEX {name} ON {table} (id)"
    return f"CREATE UNIQUE INDEX {name} ON {table} (id) USING {method}"

UNIQUE = ("pk", "con", "bt", "ha")
SETUP = ["CREATE TABLE pk (id INTEGER PRIMARY KEY, v INTEGER)", "CREATE TABLE con (id INTEGER UNIQUE, v INTEGER)",
         "CREATE TABLE bt (id INTEGER, v INTEGER)", index("bt_id", "bt", "BTREE"),
         "CREATE TABLE ha (id INTEGER, v INTEGER)", index("ha_id", "ha", "HASH"),
         "CREATE TABLE dup (id INTEGER, v INTEGER)", "INSERT INTO dup (id, v) VALUES (1, 1), (1, 2)",
         "CREATE TABLE nn (id INTEGER, v INTEGER NOT NULL)", "INSERT INTO nn (id, v) VALUES (1, 1)",
         "CREATE TABLE parent (id INTEGER PRIMARY KEY)", "INSERT INTO parent (id) VALUES (1)",
         "CREATE TABLE child (id INTEGER, p INTEGER, FOREIGN KEY (p) REFERENCES parent (id))", "INSERT INTO child (id, p) VALUES (1, 1)",
         "CREATE TABLE ck (id INTEGER, v INTEGER CHECK (v > 0))", "INSERT INTO ck (id, v) VALUES (1, 1)",
         "CREATE TABLE ct (id INTEGER, v INTEGER, CHECK (v > id))", "INSERT INTO ct (id, v) VALUES (1, 2)"]
SETUP += [f"INSERT INTO {t} (id, v) VALUES (1, 1), (2, 2)" for t in UNIQUE]
for sql in SETUP:
    code, text = say(one, sql)
    if code != "no error": print(f"SETUP {ARM}: {sql}: {code} {text}")

cases = []
for t in UNIQUE:
    cases += [("23505", f"{t} insert", f"INSERT INTO {t} (id, v) VALUES (1, 5)"),
              ("23505", f"{t} insert of two rows", f"INSERT INTO {t} (id, v) VALUES (50, 5), (1, 5)"),
              ("23505", f"{t} same key twice in one insert", f"INSERT INTO {t} (id, v) VALUES (60, 5), (60, 5)"),
              ("23505", f"{t} update", f"UPDATE {t} SET id = 1 WHERE id = 2"),
              ("23505", f"{t} insert select", f"INSERT INTO {t} (id, v) SELECT id, v FROM dup")]
cases += [("23505", "build over duplicates, BTREE", index("d1", "dup", "BTREE")),
          ("23505", "build over duplicates, HASH", index("d2", "dup", "HASH")),
          ("23502", "NOT NULL left out", "INSERT INTO nn (id) VALUES (2)"),
          ("23502", "NOT NULL with NULL", "INSERT INTO nn (id, v) VALUES (2, NULL)"),
          ("23502", "NOT NULL second row", "INSERT INTO nn (id, v) VALUES (2, 2), (3, NULL)"),
          ("23502", "NOT NULL update", "UPDATE nn SET v = NULL WHERE id = 1"),
          ("23502", "PRIMARY KEY with NULL", "INSERT INTO pk (id, v) VALUES (NULL, 1)"),
          ("23502", "PRIMARY KEY left out", "INSERT INTO pk (v) VALUES (1)"),
          ("23503", "child without parent", "INSERT INTO child (id, p) VALUES (2, 77)"),
          ("23503", "child update", "UPDATE child SET p = 77 WHERE id = 1"),
          ("23503", "parent delete", "DELETE FROM parent WHERE id = 1"),
          ("23503", "parent update", "UPDATE parent SET id = 9 WHERE id = 1"),
          ("23514", "CHECK insert", "INSERT INTO ck (id, v) VALUES (2, -1)"),
          ("23514", "CHECK update", "UPDATE ck SET v = -1 WHERE id = 1"),
          ("23514", "CHECK of the table", "INSERT INTO ct (id, v) VALUES (5, 1)")]
bad = 0
def judge(way, name, want, answer):
    global bad
    code, text = answer
    bad += code != want
    print(f"CODE {ARM} {way} {'ok   ' if code == want else 'WRONG'} {name}: {code}, wanted {want}: {text}")

for way in ("simple", "prepared"):
    for want, name, sql in cases:
        judge(way, name, want, say(one, sql, way))
        for t in UNIQUE: say(one, f"DELETE FROM {t} WHERE id > 40 OR id IS NULL")
for t in UNIQUE: judge("copy", t, "23505", say(one, f"COPY {t} (id, v) FROM STDIN|1\t9\n", "copy"))

def conflict(name, first, second, level):
    """`two` changes a row that `one` changed after the snapshot of `two`."""
    for sql in (f"BEGIN ISOLATION LEVEL {level}", "SELECT v FROM pk WHERE id = 1"): say(two, sql)
    say(one, first)
    answer = say(two, second)
    if answer[0] == "no error": answer = say(two, "COMMIT")
    say(two, "ROLLBACK")
    judge("simple", f"{name}, {level}", "40001", answer)
for level in ("REPEATABLE READ", "SERIALIZABLE"):
    conflict("update after an update", "UPDATE pk SET v = 7 WHERE id = 1", "UPDATE pk SET v = v + 1 WHERE id = 1", level)
    conflict("delete after an update", "UPDATE pk SET v = 8 WHERE id = 1", "DELETE FROM pk WHERE id = 1", level)
print(f"RESULT {ARM}: {bad} wrong codes")
if not REAL: p.kill()
