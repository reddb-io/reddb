# vlogin.py NAME=RED...   A server with a login: how many plain rows does one INSERT take over HTTP? Loopback, throwaway data.
import json, subprocess, sys, tempfile, time, urllib.request, urllib.error
def call(path, body, token=None):
    r = urllib.request.Request("http://127.0.0.1:15900" + path, json.dumps(body).encode(), {"content-type": "application/json", **({"authorization": "Bearer " + token} if token else {})})
    try: return json.loads(urllib.request.urlopen(r, timeout=300).read())
    except urllib.error.HTTPError as e: return {"ok": False, "status": e.code, "error": e.read().decode()[:260]}
bad = 0
for name, red in (a.split("=") for a in sys.argv[1:]):
    d = tempfile.mkdtemp(prefix="vlogin."); open(d + "/pw", "w").write("Only-4-a-test")
    p = subprocess.Popen([red, "server", "--role", "standalone", "--path", d + "/a.rdb", "--http", "--http-bind", "127.0.0.1:15900", "--vault", "--require-auth", "--bootstrap-preset", "production", "--bootstrap-admin", "root", "--bootstrap-admin-password-file", d + "/pw", "--bootstrap-cert-out", d + "/cert"], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
    for _ in range(200):
        try: got = call("/auth/login", {"username": "root", "password": "Only-4-a-test"}); break
        except OSError: time.sleep(.1)
    token = got.get("token") or got.get("access_token"); print(f"== {name}: login {'ok' if token else got}", flush=True)
    sql = lambda q: call("/query", {"query": q}, token)
    anonymous = call("/query", {"query": "SELECT 1"}).get("status")
    print("without a login:", anonymous)
    bad |= not token or anonymous not in (401, 403)
    print(sql("CREATE TABLE t (id INTEGER, name TEXT)").get("ok"), sql("CREATE VECTOR v DIM 128 METRIC cosine").get("ok"))
    done = 0
    for rows in (1000, 1364, 1365, 10000, 32768, 32769, 50000):
        a = sql("INSERT INTO t (id, name) VALUES " + ",".join(f"({r},'n{r}')" for r in range(rows))); done += rows if a.get("ok") else 0
        print(f"{rows} plain rows:", "ok" if a.get("ok") else a, flush=True)
        expected_ok = rows <= (32768 if name == "rows" else 1364)
        bad |= bool(a.get("ok")) != expected_ok
        if not expected_ok:
            expected_limit = "max_values_cells = 65536" if name == "rows" else "max_tokens = 8192"
            bad |= expected_limit not in a.get("error", "")
    vec = "[" + ",".join(["0.1234567"] * 128) + "]"
    vectors = 0
    for rows in (31, 32, 500):
        a = sql("INSERT INTO v VECTOR (dense, content) VALUES " + ",".join(f"({vec},'v{r}')" for r in range(rows))); print(f"{rows} vectors:", "ok" if a.get("ok") else a, flush=True)
        vectors += rows if a.get("ok") else 0
        bad |= bool(a.get("ok")) != (name == "rows" or rows <= 31)
    def counts(data):
        if isinstance(data, list):
            for row in data: yield from counts(row)
        if isinstance(data, dict):
            if "n" in data: yield data["n"]
            else:
                for item in data.values(): yield from counts(item)
    for table, expected in (("t", done), ("v", vectors)):
        n = sql("SELECT COUNT(*) AS n FROM " + table)
        print("stored:", json.dumps(n)[:300], "expected", expected)
        bad |= list(counts(n)) != [expected]
    p.kill(); p.wait(); print(open(d + "/log").read()[-600:] if not token else "")
sys.exit(bad)
