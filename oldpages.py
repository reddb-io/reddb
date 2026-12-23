# oldpages.py OLD NEW DIR: B-651 part 2. A folder with stored search data from v1.62.24: opened, compacted, scrubbed and given back to v1.62.24. Loopback, made-up data.
import os, sys
OLD, NEW, ROOT = sys.argv[1:4]
source = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "versions.py")).read().split('\nfor end in ("kill"')[0]
exec(source); N = 60; PORT = 16060
# --role primary: only a server whose rows stay in memory stores search data. No login: `red compact` refuses a folder with stored logins (also v1.62.24).
def start(red, d):
    log = open(d + "/server.log", "ab"); at = log.tell(); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--role", ROLE, "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--wire-bind", f"127.0.0.1:{PORT + 1}", "--grpc-bind", f"127.0.0.1:{PORT + 2}"], stdout=log, stderr=log, env=env)
    for _ in range(300):
        try: call("/health"); return p
        except OSError: time.sleep(0.2)
        if p.poll() is not None: break
    p.kill(); p.wait(); print("   does not start:", open(d + "/server.log", errors="replace").read()[at:][-300:].replace("\n", " ")); return None
ROLE = "primary"
def tool(red, *a):
    r = subprocess.run([red, *a], capture_output=True, text=True); return r.returncode, (r.stdout + r.stderr)[-300:].replace("\n", " ")
def searches(where):
    wrong = [n for n in range(N) if not (lambda r: isinstance(r, list) and r and r[0].get("content") == f"near {n}")(rows(f"VECTOR SEARCH {name(n)} SIMILAR TO [1,0] LIMIT 1"))]
    check(f"{where}: vector searches", not wrong, f"{N} asked, wrong {len(wrong)}")
    r = rows("SELECT id FROM docs WHERE id = 7"); check(f"{where}: document", isinstance(r, list) and len(r) == 1, str(r)[:120]); r = rows("SEARCH TEXT 'penguin' COLLECTION docs"); print("   text search:", str(r)[:120])
def size(): return round(os.path.getsize(d + "/a.rdb") / 1e6, 1)
def save(): s, t = call("/checkpoint", {}); check("checkpoint", s == 200, t[:160] if s != 200 else "")
def healthy(where): s, t = call("/health"); check(f"{where}: health", s == 200, "" if s == 200 else t[:300])
d = ROOT + "/first"; os.makedirs(d); p = start(OLD, d)
sql("CREATE TABLE keep (id INT)"); print("   documents:", sql("CREATE DOCUMENT docs")[0], [sql(f"INSERT INTO docs DOCUMENT VALUES ({{\"id\": {i}, \"note\": \"penguin number {i}\"}})")[0] for i in range(20)][:3])
fill(0, N, set()); save(); save()
s, t = call("/physical/native-vector-artifacts"); print("   v1.62.24 stored:", s, t[:300], "file", size(), "MB"); stop(p)
base = d; d = ROOT + "/open"; shutil.copytree(base, d); print("\n=== opened by the new version")
p = start(NEW, d); check("the new version starts", bool(p)); searches("before a save"); healthy("before a save")
save(); save(); searches("after a save"); healthy("after a save"); print("   file", size(), "MB")
for path, body in (("/physical/native-vector-artifacts", None), ("/physical/native-vector-artifacts/inspect", None), (f"/physical/native-vector-artifacts/{name(3)}", None), (f"/collections/{name(3)}/native-vector-artifacts/inspect", None),
                   ("/physical/native-vector-artifacts/warmup", {}), (f"/physical/native-vector-artifacts/{name(3)}/warmup", {}), (f"/collections/{name(3)}/native-vector-artifacts/warmup", {}), ("/indexes", None), ("/catalog/indexes/status", None), ("/catalog/indexes/attention", None), ("/indexes/rebuild", {})):
    s, t = call(path, body); check(f"{'POST' if body is not None else 'GET'} {path}", s == 200, t[:230] if s != 200 or "vector-artifacts" in path else f"building {t.count('building')} stale {t.count('stale')} failed {t.count('failed')} ready {t.count('ready')}")
s, t = call("/physical/native-vector-artifacts/missing"); check("an unknown collection is not found", s == 404, t[:120])
save(); healthy("after the commands"); stop(p, True)
p = start(OLD, d); check("v1.62.24 starts", bool(p)); searches("v1.62.24"); healthy("v1.62.24"); works("v1.62.24", "back"); searches("v1.62.24 after a save"); stop(p)
# `red compact` and `red scrub-paged` refuse a primary's folder in every version; a single server's folder is what they accept. Data that v1.62.24 stored: test in offline_compaction.rs.
print("\n=== compact and scrub, single server"); ROLE = "standalone"; d = ROOT + "/single"; os.makedirs(d); p = start(NEW, d); sql("CREATE TABLE keep (id INT)"); fill(0, N, set())
sql("CREATE DOCUMENT docs"); [sql(f"INSERT INTO docs DOCUMENT VALUES ({{\"id\": {i}, \"note\": \"penguin number {i}\"}})") for i in range(20)]; save(); save(); stop(p, True)
for what, args in (("scrub", ("scrub-paged", "--source", d + "/a.rdb")), ("compact", ("compact", "--source", d + "/a.rdb", "--destination-dir", d + "/small"))): code, t = tool(NEW, *args); check(what, code == 0 or "; 0 findings" in t, t if code else "")
if not code:
    d += "/small"
    for red, who in ((NEW, "the compacted folder"), (OLD, "the compacted folder with v1.62.24")): p = start(red, d); check(f"{who} starts", bool(p)); searches(who); save(); healthy(who); stop(p)
print("\nFAIL", bad); sys.exit(bool(bad))
