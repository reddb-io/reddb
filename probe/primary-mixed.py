"""primary-mixed.py CLIENT NAME=PROGRAM...   B-880: the mixed load of a server that already saves.
Linux; loopback, made-up data. The server has CPUs 1-3, the client CPU 0. Before the clock starts, every table is loaded and a checkpoint asked for by
hand has answered 200. The window is a minute. Then: checkpoints in the window (from the server's log), memory, size of the local log, kill -9, start."""
import json, os, re, shutil, subprocess, sys, time, urllib.request
from pathlib import Path
client = os.path.abspath(sys.argv[1]); programs = dict(a.split("=", 1) for a in sys.argv[2:])
P, W, SECONDS = 17200, os.path.abspath("wmixed"), int(os.environ.get("SECONDS_", "60"))
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def post(path, body):
    q = urllib.request.Request(f"http://127.0.0.1:{P}{path}", json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(q, timeout=900) as a: return a.status, a.read().decode()
def start(path, role):
    p = subprocess.Popen(["taskset", "-c", "1-3", path, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *(["--role", "primary"] if role == "primary" else [])],
        env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false", "RUST_LOG": "info,reddb::checkpoint=debug", "NO_COLOR": "1"}, stdout=open(W + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(6000):
        if p.poll() is not None: raise SystemExit("ended " + open(W + "/log", errors="replace").read()[-1500:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); return p
        except OSError: time.sleep(.05)
    raise SystemExit("no answer")
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def rss(pid): return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS"))
def written(pid): return int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{pid}/io").read(), re.M)[1]) / 2**20
def saves(since):
    with open(W + "/log", "rb") as f: f.seek(since); text = re.sub(r"\x1b\[[0-9;]*m", "", f.read().decode(errors="replace"))
    return text.count("volume delta checkpoint completed") + text.count("first publication completed"), text.count("republishes a whole"), text
def one(name, role, tables, rows, what, mix):
    shutil.rmtree(W, True); os.makedirs(W); path = os.path.abspath(programs[name]); p = start(path, role)
    subprocess.run([client, f"127.0.0.1:{P+2}", "setup", str(tables), str(rows)], check=True)
    t = time.time(); status, body = post("/checkpoint", {}); hand = time.time() - t
    if status != 200: raise SystemExit(f"checkpoint {status} {body[:300]}")
    c = subprocess.Popen(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "run", str(tables), str(rows), "48", str(SECONDS), mix, "10000000"], stdout=subprocess.PIPE, text=True)
    if c.stdout.readline() != "ON" + chr(10): raise SystemExit("client " + open(W + "/log", errors="replace").read()[-1500:])
    mark, a, wa = os.path.getsize(W + "/log"), cpu(p.pid), written(p.pid); c.stdout.readline(); b, wb = cpu(p.pid), written(p.pid)
    volume, whole, text = saves(mark); r = json.loads(c.stdout.read())
    if c.wait(): raise SystemExit("the client failed")
    mem = rss(p.pid); log = sum(f.stat().st_size for f in Path(W).rglob("*") if f.is_file() and "uwal" in f.name) / 2**20
    count = lambda: [json.loads(post("/query", {"query": f"SELECT COUNT(*) AS c, SUM(amount) AS s FROM t{k}"})[1]) for k in range(tables)]
    pick = lambda v: [json.dumps([r["values"] for r in x["result"]["records"]], sort_keys=True) for x in v]
    before = pick(count()); p.kill(); p.wait(); t = time.time(); p = start(path, role); again = time.time() - t; after = pick(count()); p.kill(); p.wait()
    show = lambda k: "/".join(str(r[k][x]) for x in ("p50", "p99", "max"))
    print(f"| {name} | {role} | {tables}x{rows:,} | {what} | {r['per_s']} | {(b - a) / SECONDS:.2f} | {show('read')} | {show('update')} | {show('insert')} | {hand:.2f} | {volume} | {whole} | {mem} | {log:.0f} | {wb - wa:.0f} | {again:.1f} | {'same' if before == after else 'WRONG'} |", flush=True)
    if before != after: print("before", before[:2], "after", after[:2], flush=True)
    return text
print("| program | role | tables | mix | per s | server CPUs | read p50/p99/max | update p50/p99/max | insert p50/p99/max | checkpoint before, s | checkpoints in the window | whole copies | memory, MB | local log, MB | written, MB | start after kill, s | rows after it |")
print("|" + "---|" * 17, flush=True)
CASES = [(n, "primary") for n in programs] + [(next(iter(programs)), "single")]
for turn in range(2):
    for tables, rows in ((16, 5000), (4, 100000)):
        for what, mix in (("mix", "75,15,10"), ("writes", "0,60,40")):
            for name, role in CASES if turn == 0 else CASES[::-1]:
                text = one(name, role, tables, rows, what, mix)
                if turn == 0: Path(f"mixed-{name}-{role}-{tables}-{what}.log").write_text(text[-400000:], "utf8")
print("END")
