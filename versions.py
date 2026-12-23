# versions.py OLD NEW DIR: B-651 with real programs. OLD is v1.62.24 as published, NEW the repaired build. Loopback, made-up data.
import json, os, shutil, subprocess, sys, time, urllib.error, urllib.request
OLD, NEW, ROOT = sys.argv[1:4]; PORT = 15960; bad = 0; FLAGS = os.environ.get("FLAGS", "--role primary").split(); PASSWORD = "made-up-password-for-this-check"
TOKEN = {}
def call(path, body=None):
    try: return 200, urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", data=None if body is None else json.dumps(body).encode(), headers={"content-type": "application/json", **TOKEN}), timeout=120).read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
def sql(q): return call("/query", {"query": q})
def rows(q):
    s, t = sql(q)
    if s != 200: return f"{s} {t[:200]}"
    return [r["values"] for r in json.loads(t)["result"]["records"]]
def start(red, d):
    log = open(d + "/server.log", "ab"); at = log.tell()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_USERNAME="root_user", REDDB_PASSWORD=PASSWORD, REDDB_SUPERVISOR_SHARED_SECRET="made-up-" + "s" * 32)
    if os.path.exists(d + "/cert.pem"): env["REDDB_CERTIFICATE"] = open(d + "/cert.pem").read().strip(); os.replace(d + "/cert.pem", d + "/key.pem")
    elif os.path.exists(d + "/key.pem"): env["REDDB_CERTIFICATE"] = open(d + "/key.pem").read().strip()
    TOKEN.clear()
    p = subprocess.Popen([red, "server", *FLAGS, "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--wire-bind", f"127.0.0.1:{PORT + 1}", "--grpc-bind", f"127.0.0.1:{PORT + 2}", "--bootstrap-preset", "production", "--bootstrap-cert-out", d + "/cert.pem", "--require-auth"], stdout=log, stderr=log, env=env)
    for _ in range(300):
        try: call("/health"); TOKEN["authorization"] = "Bearer " + json.loads(call("/auth/login", {"username": "root_user", "password": PASSWORD})[1])["token"]; return p
        except OSError: time.sleep(0.2)
        if p.poll() is not None: break
    p.kill(); p.wait(); print("   does not start:", open(d + "/server.log", errors="replace").read()[at:][-300:].replace("\n", " ")); return None
def stop(p, kill=False): p.kill() if kill else p.terminate(); print("   end:", "kill" if kill else "stop", p.wait(120))
def check(what, good, more=""):
    global bad; bad += not good; print("PASS" if good else "FAIL", what, more, flush=True)
def name(n): return f"small_{n}"  # no leading zeros: v1.62.24 only fails when the page ends inside a name, and new names must move that end
def fill(first, last, sure):
    for n in range(first, last):
        s, t = sql(f"CREATE VECTOR {name(n)} DIM 2 METRIC cosine")
        if s != 200: return n, t[:160]
        s, t = sql(f"INSERT INTO {name(n)} VECTOR (dense, content) VALUES ([1.0, 0.0], 'near {n}')")
        if s != 200: return n, t[:160]
        if sql(f"INSERT INTO keep (id) VALUES ({n})")[0] == 200: sure.add(n)
        if n % 20 == 19:
            s, t = call("/checkpoint", {})
            if s != 200: return n, "checkpoint " + t[:160]
    return last, None
def verify(where, sure, count):
    got = rows("SELECT id FROM keep"); missing = sorted(sure - {r["id"] for r in got}) if isinstance(got, list) else got
    check(f"{where}: confirmed rows", missing == [], f"{len(sure)} confirmed, missing {missing if isinstance(missing, str) else len(missing)}")
    wrong = [n for n in range(count) if not (lambda r: isinstance(r, list) and r and r[0].get("content") == f"near {n}")(rows(f"VECTOR SEARCH {name(n)} SIMILAR TO [1,0] LIMIT 1"))]
    check(f"{where}: vector searches", not wrong, f"{count} asked, wrong {len(wrong)} {wrong[:3]}")
def works(where, tag):
    s, t = sql(f"CREATE TABLE made_{tag} (id INT)"); check(f"{where}: CREATE TABLE", s == 200, t[:160] if s != 200 else "")
    s, t = call("/checkpoint", {}); check(f"{where}: checkpoint", s == 200, t[:160] if s != 200 else "")
    s, t = call("/health"); check(f"{where}: health", s == 200, "" if s == 200 else t[t.find('"issues"'):][:200])

for end in ("kill", "stop"):
    print(f"\n=== damaged by v1.62.24, ended by {end}"); d = f"{ROOT}/damaged-{end}"; os.makedirs(d); sure = set(); p = start(OLD, d); sql("CREATE TABLE keep (id INT)")
    n, error = fill(0, 400, sure); print(f"   v1.62.24 fails at vector collection {n}: {error}")
    for i in range(1000, 1050):
        if sql(f"INSERT INTO keep (id) VALUES ({i})")[0] == 200: sure.add(i)
    print("   rows confirmed after the error:", len([i for i in sure if i >= 1000])); stop(p, end == "kill")
    c = d + "-copy"; shutil.copytree(d, c); p = start(OLD, c); print("   control, v1.62.24 starts again:", bool(p));
    if p: stop(p, True)
    p = start(NEW, d); check("the repaired version starts", bool(p))
    if not p: continue
    verify("first start", sure, n); works("first start", "a")
    s, t = sql(f"DROP VECTOR {name(n)}"); print("   DROP of the collection v1.62.24 refused to create:", s, t[:160] if s != 200 else "")
    s, t = sql(f"CREATE VECTOR {name(n)} DIM 2 METRIC cosine"); check("the refused collection can be created now", s == 200, t[:160] if s != 200 else ""); m, error = fill(n + 1, n + 30, sure); check("30 more vector collections", error is None, error or ""); stop(p, True)
    p = start(NEW, d); check("starts after a kill", bool(p)); verify("after a kill", sure, n); works("after a kill", "b"); stop(p)
    p = start(NEW, d); check("starts after a stop", bool(p)); verify("after a stop", sure, n); works("after a stop", "c"); stop(p)
print("\n=== 300 vector collections with the repaired version"); d = f"{ROOT}/many"; os.makedirs(d); sure = set(); p = start(NEW, d); sql("CREATE TABLE keep (id INT)")
n, error = fill(0, 300, sure); check("300 vector collections", n == 300, error or ""); works("300", "a"); stop(p, True)
p = start(NEW, d); check("starts after a kill", bool(p)); verify("after a kill", sure, 300); works("after a kill", "b"); stop(p)
p = start(NEW, d); check("starts after a stop", bool(p)); verify("after a stop", sure, 300); works("after a stop", "c"); stop(p)
print("\n=== back to v1.62.24 below the limit"); d = f"{ROOT}/back"; os.makedirs(d); sure = set(); p = start(NEW, d); sql("CREATE TABLE keep (id INT)"); fill(0, 60, sure); works("60", "a"); stop(p)
p = start(OLD, d); check("v1.62.24 starts", bool(p)); verify("v1.62.24", sure, 60); works("v1.62.24", "b"); stop(p)
print("\nFAIL", bad); sys.exit(bool(bad))
