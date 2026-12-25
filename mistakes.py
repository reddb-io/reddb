"""mistakes.py PROGRAM...   What a client reads for mistakes in a statement: HTTP, RedWire and the PostgreSQL port, beside PostgreSQL. Linux, loopback, made-up names."""
import json, os, re, subprocess, sys, tempfile, time, urllib.error, urllib.request
programs = sys.argv[1:]; P = 45790
sys.argv = ["load", "0", str(P + 2), str(P), "none"]
from load import Wire, frame
BEFORE = ["CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)", "CREATE VIEW v AS SELECT id FROM t", "CREATE SCHEMA s", "CREATE SEQUENCE q"]
CASES = ["CREATE TABLE t (id INTEGER)", "DROP TABLE nothing", "SELECT * FROM nothing", "CREATE VIEW v AS SELECT id FROM t", "DROP VIEW nothing", "REFRESH MATERIALIZED VIEW nothing", "CREATE SCHEMA s", "DROP SCHEMA nothing",
    "CREATE SEQUENCE q", "DROP SEQUENCE nothing", "DROP POLICY nothing ON t", "CREATE SERVER f FOREIGN DATA WRAPPER csv", "CREATE SERVER f FOREIGN DATA WRAPPER csv", "CREATE SERVER g FOREIGN DATA WRAPPER nothing", "DROP SERVER nothing",
    "CREATE FOREIGN TABLE ft (id INTEGER) SERVER f OPTIONS (path '/tmp/none.csv')", "CREATE FOREIGN TABLE ft (id INTEGER) SERVER f OPTIONS (path '/tmp/none.csv')", "CREATE FOREIGN TABLE fu (id INTEGER) SERVER nothing", "DROP FOREIGN TABLE nothing",
    "ROLLBACK TO SAVEPOINT nothing", "RELEASE SAVEPOINT nothing"]
def one(s): return " ".join(str(s).split()).replace("|", "/")[:200]
def http(sql):
    try: return "ok " + one(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"}), timeout=30).read().decode())[:40]
    except urllib.error.HTTPError as e: return f"{e.code} {one(e.read().decode())}"
def psql(where, sql):
    r = subprocess.run(["psql", "-X", "-q", "-At", "-v", "VERBOSITY=verbose", where, "-c", sql], capture_output=True, text=True, timeout=30)
    return one(r.stderr) if r.returncode else "ok"
for path in programs:
    D = tempfile.mkdtemp(prefix="mistakes-"); log = open(D + "/log", "ab")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "PG"))}
    p = subprocess.Popen([os.path.abspath(path), "server", "--no-auth", "--path", D + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", "--pg-bind", f"127.0.0.1:{P+3}"], env=env, stdout=log, stderr=log)
    for _ in range(200):
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    print("\n##", path, subprocess.run([os.path.abspath(path), "--version"], capture_output=True, text=True).stdout.strip())
    for s in BEFORE: print("before:", s, "->", http(s))
    pg = f"host=127.0.0.1 port={P+3} user=reddb dbname=reddb sslmode=disable"
    print("PG port:", psql(pg, "SELECT 1")); w = Wire()
    for s in CASES:
        def wire():
            try: w.query(frame(s)); return "ok"
            except RuntimeError as e: return one(e.args[0].decode(errors="replace"))
        print(f"\n{s}\n   HTTP     {http(s)}\n   RedWire  {wire()}\n   PG port  {psql(pg, s)}", flush=True)
    p.kill(); p.wait(); text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read())
    print("\nerror lines in the log:", len(re.findall(r'"level":"ERROR"|\bERROR\b', text)))
print("\n## PostgreSQL"); own = os.environ["REAL"]; print(psql(own, "SELECT version()"))
for s in BEFORE: print("before:", s, "->", psql(own, s))
for s in CASES: print(f"{s}\n   {psql(own, s)}")
print("END")
