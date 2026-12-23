"""folders of an earlier version, and a kill after DROP TABLE. python3 drop_hypertable.py FOLDER OLD_RED NEW_RED"""
import json, pathlib, shutil, sys
from local_server import Server
base, old, new = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]; bad = 0
def sql(q):
    code, body = s.request("POST", "/query", {"query": q}, timeout=60)
    if code != 200: return "%s %s" % (code, body[:200])
    return [x.get("values", x) for x in json.loads(body).get("result", {}).get("records", [])] or "ok"
def start(red):
    global s
    s = Server(red, root); s.boot(["--no-auth", *preset])
def end(way):
    if way == "stop": s.process.terminate(); s.process.wait(120)
    else: s.process.kill(); s.process.wait()
def check(name, good, detail):
    global bad
    print("  ", "PASS" if good else "FAIL", name, str(detail)[:300]); bad += not good
def plain(): return str(sql("SHOW CREATE TABLE h"))
for preset in ([], ["--storage-preset", "embedded"], ["--storage-preset", "serverless"]):
    for way in ("stop", "kill"):
        for case in ("dropped by the old version", "dropped and made again by the old version", "dropped by the new version", "still a hypertable"):
            root = base / "d"; shutil.rmtree(root, ignore_errors=True); print("==", preset[-1:] or "default", way, "|", case)
            start(old if "new" not in case else new)
            for q in ("CREATE HYPERTABLE h TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1d'", "INSERT INTO h (ts, v) VALUES (3600000000000, 1), (9000000000000000000, 2)"): check(q[:30], sql(q)[:1] != "4", "")
            if case != "still a hypertable": print("   ", sql("DROP TABLE h"))
            if "again" in case:
                print("   ", sql("CREATE TABLE h (id INT)"), sql("INSERT INTO h (id) VALUES (7)"), sql("SELECT id FROM h"))
            end(way); start(new)
            if case == "still a hypertable":
                check("a hypertable", "CREATE HYPERTABLE h" in plain(), plain()); s.stop(); continue
            if "again" not in case:
                check("the table is gone", "4" == str(sql("SELECT * FROM h"))[:1] or sql("SELECT * FROM h") == "ok", sql("SELECT * FROM h"))
                check("CREATE TABLE", sql("CREATE TABLE h (id INT)")[:1] != "4", ""); check("INSERT", sql("INSERT INTO h (id) VALUES (7)")[:1] != "4", "")
            for again in range(2):
                check("a plain table", "CREATE TABLE h (id INT)" in plain() and "HYPERTABLE" not in plain(), plain())
                check("its row", "7" in str(sql("SELECT id FROM h")), sql("SELECT id FROM h"))
                if again == 0: end(way); start(new)
            s.stop()
print("FAILED %d" % bad if bad else "ALL PASS"); sys.exit(bool(bad))
