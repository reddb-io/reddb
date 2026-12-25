"""package_updates.py KIND CLIENTS TURNS NAME=PROGRAM[,ENV=VALUE...]...   One-row UPDATEs on 1 million rows, server on 2 CPUs, 8 GiB.
KIND saved: load, finished checkpoint, UPDATEs, kill, start. loaded: the same without the checkpoint. killed: load, kill, start.
long: load, finished checkpoint, then exactly as many UPDATEs from 8 clients as change CLIENTS percent of the rows of the distance (one UPDATE changes two), kill at once, start.
Loopback, made-up data, one fresh server per turn. Checks count and sum before and after the kill."""
import collections, json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
KIND, USERS, TURNS = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]); assert KIND in ("saved", "loaded", "killed", "long")
sides = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[4:]]
ROWS, SECONDS, CLIENTS, WIRE, HTTP = 1000000, 60, 8, 45798, 45796
print("START", KIND, USERS, flush=True)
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
def update(k, users, end, q, most=1 << 60):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end and len(out) < most: s = f"UPDATE t SET n = n + 1 WHERE id = {r.randrange(ROWS // users) * users + k}"; t = time.time(); w.query(frame(s)); out.append((t, time.time() - t))
    q.put(out)
def waits():
    text = urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=30).read().decode()
    return [int(float(re.search(rf"^reddb_checkpoint_volume_delta_headroom_{k} (\S+)", text, re.M)[1])) for k in ("waits_total", "wait_ms_max", "wait_ms_total")]
def run(ps):
    for x in ps: x.start()
def start(red, extra, D, first=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(8 << 30), RUST_LOG="info", **extra); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); first and w.query(frame(first)); return p, w, time.time() - t
        except (OSError, EOFError, RuntimeError): time.sleep(.02)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def total(w): m = re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t"))); c = re.search(rb'"counted":\s*(\d+)', w.query(frame("SELECT COUNT(*) AS counted FROM t"))); return int(c[1]) if c else None, int(m[1]) if m else None
def turn(number, name, red, extra):
    D = tempfile.mkdtemp(prefix="trial-", dir="/tmp"); p = None; many = []
    try:
        p, w, _ = start(red, extra, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        t = time.time(); many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; run(many); [x.join() for x in many]; loaded = time.time() - t
        assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while KIND in ("saved", "long"):
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        saved = time.time() - t; mark = os.path.getsize(D + "/log"); wrote, used = io(p.pid), cpu(p.pid)
        users = {"killed": 0, "long": 8}.get(KIND, USERS); distance = int(extra.get("REDDB_TRIAL_CHECKPOINT_ROWS", 16384)); most = distance * USERS // 1600 if KIND == "long" else 1 << 60; q = mp.Queue(); end = time.time() + SECONDS; many = [mp.Process(target=update, args=(k, users, end, q, most)) for k in range(users)]; run(many); seen = [x for _ in many for x in q.get(timeout=SECONDS + 300)]; [x.join() for x in many]
        n = len(seen); lat = sorted(x for _, x in seen) or [0]; worst = sorted(((x, at) for at, x in seen), reverse=True)[:12]; tens = collections.Counter(int((at - end + SECONDS) // 10) for at, _ in seen)
        wrote, used, rss, top = io(p.pid) - wrote, cpu(p.pid) - used, status(p.pid, "VmRSS"), status(p.pid, "VmHWM")
        if KIND == "long": time.sleep(4)
        waited = waits()
        if KIND == "long": p.kill(); p.wait()
        before = total(w) if KIND != "long" else (ROWS, n)
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:]); held = [int(x) for x in re.findall(r"checkpoint held writers.*?held_ms=(\d+)", text)]; copies = len(re.findall("whole collection", text)); wal = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(D) for f in fs if "wal" in f.lower()) >> 20
        for l in text.splitlines():
            if "checkpoint held writers" in l or "wrote its pages" in l or "whole collection" in l: print("LOG", name, l[:700], flush=True)
        volume = [l for l in text.splitlines() if "trigger_rows_early=" in l]; print("VOLUME", name, len(volume), *[volume[k][:1500] for k in (0, -1) if volume], sep=" | ", flush=True)
        p.kill(); p.wait(); p, w, again = start(red, extra, D, "SELECT n FROM t WHERE id = 7"); after = total(w)
        good = before == after == (ROWS, n)
        print("PACKAGE", json.dumps(dict(kind=KIND, clients=users, percent=USERS if KIND == "long" else None, distance=distance, updates=n, turn=number, program=name, updates_per_s=round(n / SECONDS), per_10_s=[tens[k] // 10 for k in range(SECONDS // 10)], wait_p50_ms=round(lat[len(lat) // 2] * 1e3, 2), wait_p99_ms=round(lat[len(lat) * 99 // 100] * 1e3, 1), writers_told_to_wait=waited[0], told_wait_ms_max=waited[1], told_wait_ms_total=waited[2], cut_ms=[int(x) for x in re.findall(r"cut_ms=(\d+)", text)], written_ms=[int(x) for x in re.findall(r"written_ms=(\d+)", text)], longest=[(round(x * 1e3), round(at - end + SECONDS, 1)) for x, at in worst], checkpoints=len(held), by_volume=len(volume), held_ms_mean=round(sum(held) / max(1, len(held))), held_ms_max=max(held, default=0), copies=copies, kb_per_update=round(wrote / max(1, n) / 1024, 1), cpu_us=round(used * 1e6 / max(1, n)), rss_mib=rss, peak_mib=top, load_s=round(loaded, 1), first_save_s=round(saved, 1), log_mib=wal, start_after_kill_s=round(again, 2), before=before, after=after, right=good)), flush=True)
        return good
    except Exception as e:
        print("PACKAGEFAIL", number, name, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for number in range(1, TURNS + 1):
    for name, (red, *extra) in sides if number % 2 else sides[::-1]: good &= turn(number, name, red, dict(x.split("=", 1) for x in extra))
sys.exit(not good)
