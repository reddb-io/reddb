"""package_updates.py KIND CLIENTS TURNS NAME=PROGRAM[,ENV=VALUE...]...   One-row UPDATEs on 1 million rows, server on 2 CPUs, 8 GiB.
KIND saved: load, finished checkpoint, UPDATEs, kill, start. loaded: the same without the checkpoint. killed: load, kill, start.
Loopback, made-up data, one fresh server per turn. Checks count and sum before and after the kill."""
import bisect, collections, datetime, gzip, json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
KIND, USERS, TURNS = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]); assert KIND in ("saved", "loaded", "killed")
sides = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[4:]]
ROWS, SECONDS, CLIENTS, WIRE, HTTP = 1000000, 60, 8, 45798, 45796
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def io(p): return {k: int(v) for k, v in (l.split(": ") for l in open(f"/proc/{p}/io"))}["write_bytes"]
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def status(p, key): return next(int(l.split()[1]) >> 10 for l in open(f"/proc/{p}/status") if l.startswith(key))
def quiet(): os.sched_setaffinity(0, {2, 3} if os.cpu_count() > 3 else {0})
def load(k):
    quiet(); w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, CLIENTS * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def update(k, users, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end: s = f"UPDATE t SET n = n + 1 WHERE id = {r.randrange(ROWS // users) * users + k}"; t = time.time(); w.query(frame(s)); out.append((t, time.time() - t))
    q.put(out)
def run(ps):
    for x in ps: x.start()
def start(red, extra, D, first=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update({"REDDB_MEMORY_BUDGET": str(8 << 30), "RUST_LOG": "info", **extra}); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); first and w.query(frame(first)); return p, w, time.time() - t
        except (OSError, EOFError, RuntimeError): time.sleep(.02)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def beside(text, seen):
    """The slowest 1% of the UPDATEs that ran beside a checkpoint, and of the others."""
    spans = []
    for l in text.splitlines():
        kind = r"\belapsed_ms" if "background checkpoint completed" in l else r"\bheld_ms" if "checkpoint held writers" in l else None
        at, ms = re.search(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?", l), kind and re.search(kind + r'"?[=:] *(\d+)', l)
        if at and ms: end = datetime.datetime.fromisoformat((at[0] + ".0")[:26] if "." not in at[0] else at[0][:26].ljust(26, "0")).replace(tzinfo=datetime.timezone.utc).timestamp(); spans.append((end - int(ms[1]) / 1000, end))
    joined = []
    for a, b in sorted(spans):
        if joined and a <= joined[-1][1]: joined[-1][1] = max(b, joined[-1][1])
        else: joined.append([a, b])
    starts = [a for a, _ in joined]; sides = {True: [], False: []}
    for at, x in seen: k = bisect.bisect_right(starts, at + x) - 1; sides[k >= 0 and joined[k][1] >= at].append(x)
    p = lambda v, q: round(sorted(v)[len(v) * q // 100] * 1e3, 1) if v else None
    return dict(checkpoint_s=round(sum(b - a for a, b in joined), 1), checkpoint_spans=len(joined), beside_n=len(sides[True]), beside_p50_ms=p(sides[True], 50), beside_p99_ms=p(sides[True], 99), else_n=len(sides[False]), else_p50_ms=p(sides[False], 50), else_p99_ms=p(sides[False], 99))
def total(w): m = re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t"))); c = re.search(rb'"counted":\s*(\d+)', w.query(frame("SELECT COUNT(*) AS counted FROM t"))); return int(c[1]) if c else None, int(m[1]) if m else None
def turn(number, name, red, extra):
    D = tempfile.mkdtemp(prefix="trial-", dir="/tmp"); p = None; many = []
    try:
        p, w, _ = start(red, extra, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        t = time.time(); many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; run(many); [x.join() for x in many]; loaded = time.time() - t
        assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while KIND == "saved":
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        saved = time.time() - t; mark = os.path.getsize(D + "/log"); wrote, used = io(p.pid), cpu(p.pid)
        users = USERS if KIND != "killed" else 0; q = mp.Queue(); end = time.time() + SECONDS; many = [mp.Process(target=update, args=(k, users, end, q)) for k in range(users)]; run(many); seen = [x for _ in many for x in q.get(timeout=SECONDS + 300)]; [x.join() for x in many]
        n = len(seen); lat = sorted(x for _, x in seen) or [0]; worst = sorted(((x, at) for at, x in seen), reverse=True)[:3]; tens = collections.Counter(int((at - end + SECONDS) // 10) for at, _ in seen)
        wrote, used, rss, top = io(p.pid) - wrote, cpu(p.pid) - used, status(p.pid, "VmRSS"), status(p.pid, "VmHWM"); before = total(w)
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:]); held = [int(x) for x in re.findall(r"checkpoint held writers.*?held_ms=(\d+)", text)]; copies = len(re.findall("whole collection", text)); wal = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(D) for f in fs if "wal" in f.lower()) >> 20
        p.kill(); p.wait(); p, w, again = start(red, extra, D, "SELECT n FROM t WHERE id = 7"); after = total(w)
        good = before == after == (ROWS, n)
        print("PACKAGE", json.dumps(dict(kind=KIND, clients=users, turn=number, program=name, updates_per_s=round(n / SECONDS), per_10_s=[tens[k] // 10 for k in range(SECONDS // 10)], wait_p50_ms=round(lat[len(lat) // 2] * 1e3, 2), wait_p99_ms=round(lat[len(lat) * 99 // 100] * 1e3, 1), longest=[(round(x * 1e3), round(at - end + SECONDS, 1)) for x, at in worst], checkpoints=len(held), held_ms_mean=round(sum(held) / max(1, len(held))), held_ms_max=max(held, default=0), copies=copies, kb_per_update=round(wrote / max(1, n) / 1024, 1), cpu_us=round(used * 1e6 / max(1, n)), rss_mib=rss, peak_mib=top, load_s=round(loaded, 1), first_save_s=round(saved, 1), log_mib=wal, start_after_kill_s=round(again, 2), **beside(text, seen), before=before, after=after, right=good)), flush=True)
        return good
    except Exception as e:
        print("PACKAGEFAIL", number, name, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        if os.path.exists(D + "/log"): os.makedirs("logs", exist_ok=True); gzip.open(f"logs/{KIND}-{number}-{name}.gz", "wb").write(open(D + "/log", "rb").read())
        shutil.rmtree(D, True)
good = True
for number in range(1, TURNS + 1):
    for name, (red, *extra) in sides if number % 2 else sides[::-1]: good &= turn(number, name, red, dict(x.split("=", 1) for x in extra))
sys.exit(not good)
