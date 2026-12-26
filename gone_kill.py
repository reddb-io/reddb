"""B-1194: a transaction changed a table, another client dropped or emptied it, COMMIT, kill -9, a start on the same files.
usage: gone_kill.py NAME=PROGRAM...      prints one line for each case and a table

Right is: after the start the table is as it was before the kill, and the other table has the row of the transaction."""
import os, shutil, subprocess, sys, tempfile
import psycopg2
from bench_common import cursor, wait

PORT = 57300
MODELS = {
    "table": ("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)", "INSERT INTO t (id, n) VALUES (1, 1), (2, 2)", "DROP TABLE t", "TRUNCATE TABLE t",
              {"insert": "INSERT INTO t (id, n) VALUES (99, 99)", "update": "UPDATE t SET n = 77 WHERE id = 1", "delete": "DELETE FROM t WHERE id = 1"}, "SELECT id, n FROM t ORDER BY id"),
    "document": ("CREATE DOCUMENT t", """INSERT INTO t DOCUMENT VALUES ({"n":1})""", "DROP COLLECTION t", "TRUNCATE COLLECTION t",
                 {"insert": """INSERT INTO t DOCUMENT VALUES ({"n":99})"""}, "SELECT COUNT(*) FROM t"),
    "key/value": ("CREATE KV t", "KV PUT t.a = '1'", "DROP KV t", "TRUNCATE COLLECTION t", {"insert": "KV PUT t.b = '99'"}, "SELECT COUNT(*) FROM t"),
}


def start(program, role, folder):
    args = [os.path.abspath(program), "server", "--path", f"{folder}/data.rdb", "--no-log-file", "--pg-bind", f"127.0.0.1:{PORT}", "--http-bind", f"127.0.0.1:{PORT + 1}"]
    if role == "primary": args += ["--role", "primary"]
    out = open(f"{folder}/log", "ab")
    p = subprocess.Popen(args, stdout=out, stderr=out); wait(PORT, p)
    return p


def rows(sql):
    cur = cursor(PORT)
    try: cur.execute(sql); return str([tuple(str(v) for v in r) for r in cur.fetchall()])
    except psycopg2.Error as error: return "no table" if "not found" in str(error).lower() or "does not exist" in str(error).lower() else f"error: {str(error).strip()[:120]}"
    finally: cur.connection.close()


def case(program, role, model, write, change):
    create, fill, drop, empty, writes, read = MODELS[model]
    folder = tempfile.mkdtemp(); p = start(program, role, folder)
    try:
        second = cursor(PORT)
        for sql in (create, fill, "CREATE TABLE other (id BIGINT PRIMARY KEY)"): second.execute(sql)
        first = cursor(PORT); first.execute("BEGIN"); first.execute(writes[write]); first.execute("INSERT INTO other (id) VALUES (1)")
        for sql in {"drop": [drop], "truncate": [empty], "drop, create": [drop, create], "nothing": []}[change]: second.execute(sql)
        answer = "ok"
        try: first.execute("COMMIT")
        except psycopg2.Error as error: answer = str(error).strip()[:120]
        before, other = rows(read), rows("SELECT id FROM other")
        p.kill(); p.wait(60); p = start(program, role, folder)
        after, other_after = rows(read), rows("SELECT id FROM other")
        return answer, before, after, other, other_after
    finally:
        p.kill(); p.wait(60); shutil.rmtree(folder, ignore_errors=True)


wrong = {}; total = 0
programs = [a.split("=", 1) for a in sys.argv[1:]]
for name, program in programs:
    wrong[name] = []; total = 0
    for role in ("standalone", "primary"):
        for model in MODELS:
            for write in MODELS[model][4]:
                for change in ("nothing", "drop", "truncate", "drop, create"):
                    answer, before, after, other, other_after = case(program, role, model, write, change); total += 1
                    good = before == after and other == other_after and not before.startswith("error") and (answer != "ok" or other == "[('1',)]")
                    print(f"{'right' if good else 'WRONG'} | {name} | {role} | {model} | {write} | {change} | COMMIT {answer} | before {before} | after {after} | other {other} {other_after}", flush=True)
                    if not good: wrong[name].append((role, model, write, change))
print("\n| Program | Cases | Wrong after the start | without replication | primary |\n|---|---|---|---|---|")
for name in wrong:
    print(f"| {name} | {total} | {len(wrong[name])} | {sum(w[0] == 'standalone' for w in wrong[name])} | {sum(w[0] == 'primary' for w in wrong[name])} |")
raise SystemExit(1 if wrong.get("repaired") else 0)
