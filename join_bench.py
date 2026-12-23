# python3 join_bench.py NEW_FOLDER NAME=RED [NAME=RED ...]
# B-657: time, peak memory and answers of joins with ORDER BY and LIMIT, one server at a time. Linux only.
import hashlib, json, os, subprocess, sys, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); os.makedirs(OUT); PORT = int(os.environ.get("PORT", 56430))
def query(sql):
    r = urllib.request.Request(f"http://127.0.0.1:{PORT}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(r, timeout=900) as x: return x.read()
def start(red, name):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--path", f"{OUT}/{name}.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT+1}", "--wire-bind", f"127.0.0.1:{PORT+2}"], env=env, stdin=subprocess.DEVNULL, stdout=open(f"{OUT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        try: urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health", timeout=5); return p
        except Exception:
            if p.poll() is not None: sys.exit("no start: " + open(f"{OUT}/{name}.log").read()[-2000:])
            time.sleep(.2)
    sys.exit("no answer")
def mem(p, key):
    return int(open(f"/proc/{p.pid}/status").read().split(key + ":")[1].split()[0]) // 1024
def records(raw):
    a = json.loads(raw); return a.get("result", a).get("records", a)
J = "FROM l a JOIN ten t ON a.grp = t.grp"
Q = {
    "join 1M, ORDER BY text LIMIT 10": f"SELECT a.id, a.a, t.n {J} ORDER BY a.a LIMIT 10",
    "join 1M, ORDER BY number DESC LIMIT 10 OFFSET 20": f"SELECT a.id, t.n {J} ORDER BY a.m DESC LIMIT 10 OFFSET 20",
    "join 1M, two columns, NULLs, LIMIT 100": f"SELECT a.id, a.z, t.n {J} ORDER BY a.z, t.n DESC LIMIT 100",
    "join 1M, WHERE, LIMIT 10": f"SELECT a.id, a.a, t.n {J} WHERE a.m > 50000 AND t.n < 8 ORDER BY a.a DESC LIMIT 10",
    "join 1M, expression, LIMIT 10": f"SELECT a.id, a.m, t.n {J} ORDER BY a.m * 2 - a.id LIMIT 10",
    "join 1M, LIMIT 50000": f"SELECT a.id, t.n {J} ORDER BY a.m LIMIT 50000",
    "join 1M, no ORDER BY": f"SELECT a.id, t.n {J}",
    "join 100k, ORDER BY, no LIMIT": "SELECT a.id, r.n FROM l a JOIN r ON a.id = r.id ORDER BY a.m",
    "left join 100k, LIMIT 10": "SELECT a.id, r.n FROM l a LEFT JOIN r ON a.id = r.id ORDER BY r.n DESC, a.id LIMIT 10",
    "small join, LIMIT 10": "SELECT t.n, r.id FROM ten t JOIN r ON t.n = r.id ORDER BY r.n LIMIT 10",
    "table 100k, LIMIT 10": "SELECT id, a FROM l ORDER BY a LIMIT 10",
    "table 100k, no LIMIT": "SELECT id, m FROM l ORDER BY m",
}
result = {}
for name, red in (x.split("=", 1) for x in sys.argv[2:]):
    p = start(red, name); result[name] = {}
    for sql in ("CREATE TABLE l (id INT, grp INT, m INT, z INT, a TEXT, b TEXT)", "CREATE TABLE r (id INT, n INT)", "CREATE TABLE ten (grp INT, n INT)"): query(sql)
    for k in range(0, 100000, 500):
        query("INSERT INTO l (id, grp, m, z, a, b) VALUES " + ", ".join(f"({i}, 1, {i * 7919 % 100003}, {'NULL' if i % 9 == 0 else i * 31 % 50}, 'a{i * 104729 % 100000:039d}', 'b{i:039d}')" for i in range(k, k + 500)))
        query("INSERT INTO r (id, n) VALUES " + ", ".join(f"({i * 2}, {i * 7907 % 1009})" for i in range(k, k + 500)))
    query("INSERT INTO ten (grp, n) VALUES " + ", ".join(f"(1, {i})" for i in range(10)))
    for title, sql in Q.items():
        times = []; base = mem(p, "VmRSS"); open(f"/proc/{p.pid}/clear_refs", "w").write("5")
        for call in range(7 if title.startswith("small") else 3):
            t = time.monotonic(); raw = query(f"{sql} -- {call}"); times.append(time.monotonic() - t)
        rows = records(raw)
        result[name][title] = (min(times), mem(p, "VmHWM") - base, len(rows), hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:12])
        print(name, title, result[name][title], flush=True)
    p.terminate(); p.wait(300)
names = list(result); bad = 0
print("\n| query | " + " | ".join(f"{n}: s | {n}: MB more" for n in names) + " | rows | same answer |\n|---|" + "---|" * (2 * len(names) + 2))
for title in Q:
    got = [result[n][title] for n in names]; same = len({g[2:] for g in got}) == 1; bad += not same
    print(f"| {title} | " + " | ".join(f"{g[0]:.3f} | {g[1]}" for g in got) + f" | {got[0][2]} | {'yes' if same else 'NO'} |")
sys.exit(bad and 1)
