"""trial_updates.py NAME=PROGRAM[,ENV=VALUE...]...   One-row UPDATEs after a finished first save, 1 million rows, 4 clients, server on 2 CPUs, 2 GiB.
Loopback, made-up data, one fresh server per turn. Checks the sum before and after a kill."""
import json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[1:]]
ROWS, SECONDS, CLIENTS, WIRE, HTTP = int(os.environ.get('ROWS', '1000000')), 60, int(os.environ.get('CLIENTS', '8')), 45798, 45796
TURNS, KILLS, LONG = int(os.environ.get('TURNS', '3')), int(os.environ.get('KILLS', '4')), int(os.environ.get('NOTE_BYTES', '0'))
MANY, BUDGET = int(os.environ.get('STATEMENT_ROWS', '1')), int(os.environ.get('BUDGET_MIB', '2048'))
PART = ROWS // (CLIENTS + 1)  # the last part is for the UPDATEs of one row beside large ones
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def note(i): return random.Random(i).randbytes(LONG // 2).hex() if LONG else NOTE
def io(p): return {k: int(v) for k, v in (l.split(": ") for l in open(f"/proc/{p}/io"))}["write_bytes"]
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def status(p, key): return next(int(l.split()[1]) >> 10 for l in open(f"/proc/{p}/status") if l.startswith(key))
def quiet(): os.sched_setaffinity(0, {2, 3} if os.cpu_count() > 3 else {0})
def load(k):
    quiet(); w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, CLIENTS * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{note(i)}')" for i in range(s, s + 500))))
def sql(k, r):
    if MANY == 1: return f"UPDATE t SET n = n + 1 WHERE id = {r.randrange(ROWS)}"
    first = k * PART + r.randrange(PART - MANY); return f"UPDATE t SET n = n + 1 WHERE id >= {first} AND id < {first + MANY}"
def beside(k, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(99 + k); out = []
    while time.time() < end: s = f"UPDATE t SET n = n + 1 WHERE id = {CLIENTS * PART + r.randrange(PART)}"; t = time.time(); w.query(frame(s)); out.append(time.time() - t)
    q.put(out)
def update(k, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end: s = sql(k, r); t = time.time(); w.query(frame(s)); out.append(time.time() - t)
    q.put(out)
def hit(k, seed, q):
    # Until the server is killed: every answered UPDATE has to be there afterwards.
    quiet(); r = random.Random(seed); done = 0
    try:
        w = Wire(); w.s.settimeout(300)
        while True: w.query(frame(sql(k, r))); done += MANY
    except (OSError, EOFError): pass
    q.put(done)
def run(ps):
    for x in ps: x.start()
def disk(D):
    # One entry for each start: class of the disk, first write in microseconds, wait of a group of commits.
    text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read())
    return [tuple(m[1].strip('"') if (m := re.search(rf"\b{k}=(\S+)", l)) else None for k in ("storage_tier", "baseline_fsync_us", "group_commit_window_us")) for l in text.splitlines() if "baseline_fsync_us=" in l]
def start(red, extra, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(BUDGET << 20), RUST_LOG="info,reddb_server::storage::unified::store::checkpoint_slices=debug,reddb::storage::startup=debug", **extra); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w, time.time() - t
        except (OSError, EOFError): time.sleep(.1)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def total(w): m = re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t"))); return int(m[1]) if m else None
def turn(number, name, red, extra):
    D = tempfile.mkdtemp(prefix="trial-", dir="/tmp"); p = None; many = []
    try:
        p, w, _ = start(red, extra, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        t = time.time(); many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; run(many); [x.join() for x in many]; loaded = time.time() - t
        assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while True:
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        saved = time.time() - t; mark = os.path.getsize(D + "/log"); wrote, used = io(p.pid), cpu(p.pid)
        q = mp.Queue(); end = time.time() + SECONDS; many = [mp.Process(target=update, args=(k, end, q)) for k in range(CLIENTS)]; q1 = mp.Queue(); ones = [mp.Process(target=beside, args=(k, end, q1)) for k in range(4 if MANY > 1 else 0)]; run(many + ones); one = sorted(x for _ in ones for x in q1.get(timeout=SECONDS + 300)); lat = sorted(x for _ in many for x in q.get(timeout=SECONDS + 300)); [x.join() for x in many + ones]; many += ones
        n = len(lat) * MANY + len(one); wrote, used, rss, top = io(p.pid) - wrote, cpu(p.pid) - used, status(p.pid, "VmRSS"), status(p.pid, "VmHWM"); before = total(w)
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:]); held = [int(x) for x in re.findall(r"checkpoint held writers.*?held_ms=(\d+)", text)]
        late = [(int(a), int(b)) for a, b in re.findall(r"written_ms=(\d+).*?cut_ms=(\d+)", text)]; copies = len(re.findall("whole collection", text))
        cuts = [(int(r), int(o), int(k), round(float(m), 1), int(h), int(t)) for r, o, k, m, h, t in re.findall(r"rows=(\d+) left_out=(\d+) slices=(\d+) held_max_ms=([\d.]+) held_total_ms=(\d+) took_ms=(\d+)", text)]; early = re.findall(r"the slices of a delta end early.*|a reader ends the slices.*", text); phases = re.findall(r"checkpoint held writers.*", text)
        print(chr(10).join(l[:400] for l in early[:3] + phases[-2:]), flush=True)
        p.kill(); p.wait(); killed = os.path.getsize(D + "/log"); files = {f: os.path.getsize(D + "/" + f) >> 10 for f in os.listdir(D) if f != "log" and os.path.isfile(D + "/" + f)}
        p, w, again = start(red, extra, D); after = total(w); statements = len(lat)
        if one: print("BESIDE", name, json.dumps(dict(statement_rows=MANY, budget_mib=BUDGET, statements=statements, one_row_per_s=round(len(one) / SECONDS), one_row_p99_ms=round(one[len(one) * 99 // 100] * 1e3, 1), one_row_max_ms=round(one[-1] * 1e3), taken_by_another=len(re.findall("another checkpoint took the delta", text)), copies=copies)), flush=True)
        print("START", name, round(again, 1), "s, files KiB", files, flush=True)
        if again > 1:
            with open(D + "/log", errors="replace") as f: f.seek(killed); print(chr(10).join("  " + re.sub(r"\x1b\[[0-9;]*m", "", l.rstrip())[11:300] for l in f.readlines()[:45]), flush=True)
        under, fine, known = [], after == n, after
        for k in range(KILLS):
            q = mp.Queue(); many = [mp.Process(target=hit, args=(c, number * 1000 + k * 100 + c, q)) for c in range(CLIENTS)]; run(many)
            time.sleep(random.Random(number * 10 + k).uniform(5, 14)); wal = sum(os.path.getsize(D + "/" + f) for f in os.listdir(D) if "uwal" in f) >> 20
            p.kill(); p.wait(); done = sum(q.get(timeout=60) for _ in many); [x.join() for x in many]; killed = os.path.getsize(D + "/log")
            p, w, took = start(red, extra, D); now = total(w); ok = known + done <= now <= known + done + CLIENTS * MANY; fine &= ok; known = now
            under.append((wal, round(took, 1), ok)); print("UNDERLOAD", name, "log MiB", wal, "start s", round(took, 1), "answered", done, "right", ok, flush=True)
            with open(D + "/log", errors="replace") as f: f.seek(killed); found = re.findall(r"phase=\"?(\w+)\"? elapsed=([\d.]+\S*)", re.sub(r"\x1b\[[0-9;]*m", "", f.read()))
            print("   PHASES", " ".join(f"{a}={b}" for a, b in found if not b.endswith("µs")), flush=True)
        after = n if fine else -1; slow = sum(x for x in lat if x > .1) / (CLIENTS * SECONDS); moment = sum(x * x for x in lat) / 2 / (CLIENTS * SECONDS)
        print("TRIAL", json.dumps(dict(turn=number, kills=under, disk=disk(D), time_in_waits_over_100_ms_pct=round(slow * 100, 1), mean_wait_at_a_random_moment_ms=round(moment * 1e3, 1), program=name, updates_per_s=round(n / SECONDS), wait_p50_ms=round(lat[statements // 2] * 1e3, 2), wait_p99_ms=round(lat[statements * 99 // 100] * 1e3, 1), wait_p999_ms=round(lat[statements * 999 // 1000] * 1e3, 1), wait_max_ms=round(lat[-1] * 1e3), over_20_ms=sum(x > .02 for x in lat), over_100_ms=sum(x > .1 for x in lat), all_checkpoints=len(late), kb_per_update=round(wrote / n / 1024, 1), cpu_us=round(used * 1e6 / n), checkpoints=len(held), held_ms_mean=round(sum(held) / max(1, len(held))), held_ms_max=max(held, default=0), late=late[:4], copies=copies, slices=cuts[-6:], slice_max_ms=max((c[3] for c in cuts), default=0), early=len(early), rss_mib=rss, peak_mib=top, load_s=round(loaded, 1), first_save_s=round(saved, 1), restart_s=round(again, 1), right=before == n and after == n)), flush=True)
        return before == n and after == n
    except Exception as e:
        print("TRIALFAIL", number, name, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for number in range(1, TURNS + 1):
    for name, (red, *extra) in sides if number % 2 else sides[::-1]: good &= turn(number, name, red, dict(x.split("=", 1) for x in extra))
sys.exit(not good)
