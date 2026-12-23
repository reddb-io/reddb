"""Folders of an earlier version, and a kill after DROP TABLE. python3 drop_hypertable.py FOLDER OLD_RED NEW_RED"""
import json, pathlib, shutil, sys
from local_server import Server
base, old, new = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]; bad = 0
HOUR = 3600000000000; ROWS = 6000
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
def check(name, good, detail=""):
    global bad
    print("  ", "PASS" if good else "FAIL", name, str(detail)[:300]); bad += not good
def fine(q): out = sql(q); check(q[:60], not str(out).startswith(("4", "5")), "" if out == "ok" else out)
def shown(): return str(sql("SHOW CREATE TABLE h"))
def fill(): 
    for at in range(0, ROWS, 1000): fine("INSERT INTO h (ts, id) VALUES " + ", ".join("(%d, %d)" % (HOUR + i * HOUR // 1000, i) for i in range(at, at + 1000)))
def rows(name):
    whole, part = sql("SELECT COUNT(*) AS n, SUM(id) AS total FROM h"), sql("SELECT COUNT(*) AS n FROM h WHERE ts >= %d AND ts < %d" % (2 * HOUR, 4 * HOUR))
    check(name + ": every row", str(ROWS) in str(whole) and str(ROWS * (ROWS - 1) // 2) in str(whole) and "2000" in str(part), "%s %s" % (whole, part))
    one = sql("SELECT id FROM h WHERE ts = %d" % (3 * HOUR)); check(name + ": one row", "2000" in str(one), one)
def checkpoint(): return s.request("POST", "/checkpoint", {}, timeout=60)[0]
for preset in ([], ["--storage-preset", "embedded"], ["--storage-preset", "serverless"]):
    for way in ("stop", "kill"):
        for case in ("dropped by the old version", "dropped and made again by the old version", "dropped by the new version", "still a hypertable"):
            root = base / "d"; shutil.rmtree(root, ignore_errors=True); print("==", preset[-1:] or "default", way, "|", case, flush=True)
            start(new if case == "dropped by the new version" else old)
            fine("CREATE HYPERTABLE h TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1d'"); fill(); checkpoint(); checkpoint()
            if case != "still a hypertable": print("   ", sql("DROP TABLE h"))
            if "again" in case:
                fine("CREATE TABLE h (ts BIGINT, id INT)"); fill(); print("    checkpoints", checkpoint(), checkpoint())
                print("    chunks", sql("SHOW CHUNKS h") if False else "", shown()[:160]); rows("old version")
            end(way); start(new)
            if case == "still a hypertable":
                check("a hypertable", "CREATE HYPERTABLE h" in shown(), shown()); rows("new version"); s.stop(); continue
            if "again" not in case:
                gone = sql("SELECT * FROM h LIMIT 1"); check("the table is gone", gone == "ok" or str(gone)[:1] == "4", gone)
                fine("CREATE TABLE h (ts BIGINT, id INT)"); fill()
            check("a plain table", "CREATE TABLE h (" in shown() and "HYPERTABLE" not in shown(), shown()); rows("new version")
            print("    checkpoint", checkpoint()); rows("after a checkpoint"); end(way); start(new)
            check("a plain table after a restart", "HYPERTABLE" not in shown(), shown()); rows("after a restart"); end("stop")
            start(old); rows("back to the old version"); s.stop()
print("FAILED %d" % bad if bad else "ALL PASS"); sys.exit(bool(bad))
