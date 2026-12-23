"""Does `COPY t FROM '<file>'` store the same as `INSERT`?   python copy_check.py PROGRAM FOLDER
Every case runs twice on an own table: once with INSERT, once with COPY of the same made-up rows. Prints both answers."""
import sys, shutil, json; from pathlib import Path
prog, folder = sys.argv[1], sys.argv[2]
sys.argv = [sys.argv[0], prog, folder, "none"]; exec((Path(__file__).parent / "lost_list.py").read_text("utf8").split("for case in cases:")[0])
d = base / "copy"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); bad = 0
import atexit; atexit.register(lambda: s.p.kill())
def lit(v): return "NULL" if v is None else str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else "'" + v.replace("'", "''") + "'"
def ask(sql):
    try: r = s.q(sql)["result"]["records"]; return [x["values"] for x in r]
    except Exception as e: return "ERROR " + str(e)[:140]
def case(name, columns, rows, *selects, before=(), cols=None, raw=None):
    global bad; got = []
    for way in ("insert", "copy"):
        t = f"{name}_{way}"; c = cols or [x.split()[0] for x in columns.split(",")]
        s.q(f"CREATE TABLE {t} ({columns})"); [s.q(b.format(t=t)) for b in before]
        try:
            if way == "insert":
                for r in rows: s.q(f"INSERT INTO {t} ({','.join(c)}) VALUES ({','.join(lit(v) for v in r)})")
            else:
                f = d / f"{t}.csv"; f.write_text(raw or "\n".join([",".join(c)] + [",".join("" if v is None else str(v) for v in r) for r in rows]) + "\n", encoding="utf8", newline="")
                s.q(f"COPY {t} FROM '{f.as_posix()}' WITH (FORMAT csv, HEADER true)")
            done = "stored"
        except Exception as e: done = "ERROR " + str(e)[:160]
        got.append([done] + [ask(q.format(t=t)) for q in selects])
    same = json.dumps(got[0][1:], sort_keys=True) == json.dumps(got[1][1:], sort_keys=True); bad += not same
    print("SAME " if same else "OTHER", name); [print("     ", w, json.dumps(g, ensure_ascii=False)[:420]) for w, g in zip(("insert", "copy  "), got) if not same]
case("plain", "id INT, name TEXT", [(1, "a"), (2, "b")], "SELECT id, name FROM {t} ORDER BY id", "SELECT COUNT(*) AS n FROM {t}")
case("text", "id INT, name TEXT", [(1, "é ü 日本")], "SELECT name FROM {t}")
case("numbertext", "id INT, zip TEXT", [(1, "00123"), (2, "true"), (3, "1e3")], "SELECT id, zip FROM {t} ORDER BY id", "SELECT id FROM {t} WHERE zip = '00123'")
case("types", "id INT, d DATE, ts TIMESTAMP, m DECIMAL, f FLOAT", [(1, "2026-01-31", "2026-01-31T10:00:00Z", "12.50", 3)], "SELECT d, ts, m, f FROM {t}", "SELECT id FROM {t} WHERE d = '2026-01-31'", "SELECT id FROM {t} WHERE m > 12")
case("idindex", "id INT, name TEXT", [(1, "a"), (2, "b")], "SELECT name FROM {t} WHERE id = 2")
case("ownindex", "id INT, amount INT", [(1, 10), (2, 20)], "SELECT id FROM {t} WHERE amount = 20", before=("CREATE INDEX ix_{t} ON {t} (amount) USING BTREE",))
case("indexfirst", "id INT, amount INT", [(1, 10), (2, 20)], "SELECT id FROM {t} WHERE amount = 20", "SELECT amount FROM {t} WHERE id = 2", before=("CREATE INDEX ix_{t} ON {t} (amount) USING BTREE", "INSERT INTO {t} (id, amount) VALUES (90, 90)"))
case("hashindex", "id INT, amount INT", [(1, 10), (2, 20)], "SELECT id FROM {t} WHERE amount = 20", before=("CREATE INDEX ix_{t} ON {t} (amount) USING HASH", "INSERT INTO {t} (id, amount) VALUES (90, 90)"))
case("notnull", "id INT, amount INT NOT NULL", [(1, None)], "SELECT COUNT(*) AS n FROM {t}")
case("unique", "id INT, amount INT UNIQUE", [(1, 10), (2, 10)], "SELECT COUNT(*) AS n FROM {t}")
case("primary", "id INT PRIMARY KEY, amount INT", [(1, 10), (1, 20)], "SELECT COUNT(*) AS n FROM {t}")
case("default", "id INT, amount INT DEFAULT 7", [(1,)], "SELECT amount FROM {t}", cols=["id"])
case("wrongtype", "id INT, amount INT", [(1, "abc")], "SELECT COUNT(*) AS n FROM {t}")
case("unknowncol", "id INT, amount INT", [(1, 2, 3)], "SELECT COUNT(*) AS n FROM {t}", cols=["id", "amount", "zzz"])
# in the middle of the file a row can't be read
f = d / "half.csv"
s.q("CREATE TABLE half (id INT, amount INT UNIQUE)"); f.write_text("id,k\n1,1\n2,2\n3,\"x\n", encoding="utf8"); print("broken file:", ask(f"COPY half FROM '{f.as_posix()}' WITH (FORMAT csv, HEADER true)"), ask("SELECT COUNT(*) AS n FROM half"))
print("missing table:", ask(f"COPY nothere FROM '{(d / 'plain_copy.csv').as_posix()}' WITH (FORMAT csv, HEADER true)"))
# a transaction on one connection
c = http.client.HTTPConnection("127.0.0.1", s.port, timeout=60)
print("rows after kill:"); before = ask("SELECT COUNT(*) AS n FROM plain_copy"); s.p.kill(); s.p.wait(); s = Server(d); print("  before", before, "after", ask("SELECT COUNT(*) AS n FROM plain_copy"), "indexfirst after a restart", ask("SELECT id FROM indexfirst_copy WHERE amount = 20"))
f = d / "speed.csv"; f.write_text("num,name\n" + "".join(f"{i},n{i}\n" for i in range(10000)), encoding="utf8"); s.q("CREATE TABLE speed (num INT, name TEXT)"); t = time.time(); s.q(f"COPY speed FROM '{f.as_posix()}' WITH (FORMAT csv, HEADER true)"); print("10,000 rows:", round(time.time() - t, 2), "s")
s.p.kill(); s.p.wait(); s.out.close(); print("different:", bad)
