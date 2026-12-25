"""shapes.py ROWS TURNS SHAPES KINDS NAME=PROGRAM...   SHAPES: clients x rows per INSERT, 8x500,16x1000. KINDS: key (growing key), index (and an index on a small group), random (and an index on random numbers).
BUDGET in bytes. Loopback, made-up data, one fresh server per load. Server on CPUs 0 and 1, clients on 2 and 3 (SERVER_CPUS, CLIENT_CPUS); the statements are ready before the clock starts."""
import gzip, json, multiprocessing as mp, os, re, shutil, statistics, subprocess, sys, tempfile, time, urllib.error, urllib.request
rows, turns = int(sys.argv[1]), int(sys.argv[2]); shapes = [tuple(map(int, s.split("x"))) for s in sys.argv[3].split(",")]; kinds = sys.argv[4].split(","); programs = [a.split("=", 1) for a in sys.argv[5:]]; WIRE, HTTP = 45798, 45796
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
# NOTE_BYTES: a longer text in each row. KILL: the server is killed at the end of the load and starts again.
NOTE = (NOTE * (int(os.environ.get("NOTE_BYTES", "0")) // len(NOTE) + 1))[:int(os.environ.get("NOTE_BYTES", "0")) or None]; KILL = bool(os.environ.get("KILL"))
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def io(p): return {k: int(v) for k, v in (l.split(": ") for l in open(f"/proc/{p}/io"))}["write_bytes"]
def peak(p): return next(int(l.split()[1]) >> 10 for l in open(f"/proc/{p}/status") if l.startswith("VmHWM"))
def metrics():
    m = {}
    for l in urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=60).read().decode().splitlines():
        if l.startswith("reddb_checkpoint_") and "{" not in l: k, _, v = l.rpartition(" "); m[k[17:]] = float(v)
    return m
def save():
    t = time.time()
    while True:
        try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=300).read(); return time.time()
        except urllib.error.HTTPError as e:
            if e.code != 503 or time.time() - t > 400: raise
def client(k, clients, per, ready, go, q):
    os.sched_setaffinity(0, eval(os.environ.get("CLIENT_CPUS", "{2, 3}"))); w = Wire(); w.s.settimeout(300); out = []
    todo = [frame("INSERT INTO t (code, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 50}, {i * 7919 % 1000003}, '{NOTE}')" for i in range(s, min(s + per, rows)))) for s in range(k * per, rows, clients * per)]
    ready.release(); go.wait()
    for f in todo: t = time.time(); w.query(f); out.append((time.time(), time.time() - t))
    q.put(out)
def keep(log, name):
    # The server's own log of every run, compressed.
    if os.path.exists(log): os.makedirs("logs", exist_ok=True); gzip.open(f"logs/{name}.gz", "wb").write(open(log, "rb").read())
def one(turn, clients, per, kind, name, red):
    D = tempfile.mkdtemp(prefix="shape-", dir="/tmp"); log = open(D + "/log", "ab"); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=os.environ["BUDGET"], RUST_LOG="info"); ps = []
    start = lambda: subprocess.Popen(["taskset", "-c", os.environ.get("SERVER_CPUS", "0,1"), red, "server", "--no-auth", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    p = start()
    try:
        for _ in range(240):
            try: w = Wire(); break
            except (OSError, EOFError): time.sleep(.25)
        w.s.settimeout(300)
        w.query(frame(f"CREATE TABLE t (code INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"))
        if kind == "index": w.query(frame("CREATE INDEX t_grp ON t (grp) USING BTREE"))
        if kind == "random": w.query(frame("CREATE INDEX t_amount ON t (amount) USING BTREE"))
        ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=client, args=(k, clients, per, ready, go, q)) for k in range(clients)]
        for x in ps: x.start()
        for x in ps:
            if not ready.acquire(timeout=120): raise RuntimeError("a client is not ready")
        c, d, t0 = cpu(p.pid), io(p.pid), time.time(); go.set(); done = []
        for _ in ps: done += q.get(timeout=1500)
        done.sort(); end = done[-1][0]; lat = sorted(x for _, x in done); seconds = [0] * (int(end - t0) + 1)
        for t, _ in done: seconds[int(t - t0)] += per // 1000 or per / 1000
        used, m = cpu(p.pid) - c, metrics(); saved = end if KILL else save(); wrote = io(p.pid) - d; top = peak(p.pid); again = wal = -1
        if KILL:
            p.kill(); p.wait(); wal = sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(D) for f in fs if "wal" in (a[len(D):] + f).lower()) >> 20; again = time.time(); p = start()
            while True:
                if p.poll() is not None or time.time() - again > 600: raise RuntimeError("no start after the kill")
                try: w = Wire(); break
                except (OSError, EOFError): time.sleep(.02)
            w.s.settimeout(300); w.query(frame(f"SELECT code FROM t WHERE code = {rows - 1}")); again = round((time.time() - again) * 1e3)
        total = re.search(rb'"n":\s*(\d+)', w.query(frame("SELECT COUNT(*) AS n FROM t"))); right = bool(total) and int(total[1]) == rows
        files = sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(D) for f in fs if f != "log") >> 20
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()); reasons = {}
        for l in text.splitlines():
            how = "writers wait" if "republishes a whole collection" in l else "ahead" if "is copied ahead" in l else None
            if how: r = re.search(r'reason="?([^"]*?)"?(?: \w+=|$)', l); r = f"{how}: {r[1] if r else '?'}"; reasons[r] = reasons.get(r, 0) + 1
        took = [(int(m[2]), int(m[3])) for m in re.finditer(r'source="?([^" ]*)"? elapsed_ms=(\d+).*? rows=(\d+).*background checkpoint completed|background checkpoint completed.*?source="?([^" ]*)"? elapsed_ms=(\d+).*? rows=(\d+)', text) if m[2]] or [(int(m[1]), int(m[2])) for m in re.finditer(r'background checkpoint completed.*? elapsed_ms=(\d+).*? rows=(\d+)', text)]
        ten = lambda v: round(statistics.median(x for x, _ in v)) if v else -1
        r = dict(first_ten_ms=ten(took[:10]), last_ten_ms=ten(took[-10:]), background=len(took), rows_each=round(statistics.median(x for _, x in took)) if took else -1, shape=f"{clients}x{per}", kind=kind, program=name, turn=turn, rows_per_s=round(rows / (end - t0)), until_saved=round(rows / (saved - t0)), wait_p50_ms=round(lat[len(lat) // 2] * 1e3), wait_p99_ms=round(lat[len(lat) * 99 // 100] * 1e3), longest_ms=round(lat[-1] * 1e3), bytes_per_row=round(wrote / rows), files_mib=files, peak_mib=top, cpus=round(used / (end - t0), 2), cpu_us_per_row=round(used * 1e6 / rows, 2), checkpoints=int(m.get("volume_delta_completed_total", -1)), room_waits=int(m.get("volume_delta_headroom_waits_total", -1)), room_wait_max_ms=int(m.get("volume_delta_headroom_wait_ms_max", -1)), hold_max_ms=int(m.get("lock_hold_ms_max", -1)), hold_total_ms=int(m.get("lock_hold_ms_total", -1)), aborted=int(m.get("volume_delta_off_lock_aborted_total", -1)), right=right, restart_ms=again, wal_mib=wal, stops_pct=round(100 * sum(b - a for a, b in zip([t0] + [t for t, _ in done], [t for t, _ in done]) if b - a > .1) / (end - t0), 1), disk=sorted(set(re.findall(r'storage_tier="?(\w+)', text))), sync_us=[int(x) for x in re.findall(r'baseline_fsync_us=(\d+)', text)])
        print("SHAPE", json.dumps(dict(r, each_checkpoint_ms=[x for x, _ in took], whole_copies=reasons, thousand_rows_each_second=seconds)), flush=True); return r
    except Exception as e:
        print("SHAPEFAIL", name, clients, per, kind, turn, repr(e)[:300], open(D + "/log", errors="replace").read()[-800:], flush=True)
    finally:
        [x.kill() for x in ps if x.is_alive()]; p.kill(); p.wait(); keep(D + "/log", f"{clients}x{per}-{kind}-{name}-{turn}"); shutil.rmtree(D, True)
got, fails = {}, 0
for turn in range(turns):
    for clients, per in shapes:
        for kind in kinds:
            order = programs[turn % len(programs):] + programs[:turn % len(programs)]
            for name, red in order if turn % 2 == 0 else order[::-1]:
                r = one(turn, clients, per, kind, name, os.path.abspath(red)); fails += not (r and r["right"])
                if r: got.setdefault((r["shape"], kind, name), []).append(r)
cols = ("rows_per_s", "until_saved", "longest_ms", "wait_p99_ms", "bytes_per_row", "files_mib", "peak_mib", "cpus", "cpu_us_per_row", "checkpoints", "room_wait_max_ms", "hold_max_ms", "hold_total_ms", "stops_pct", "restart_ms", "wal_mib", "background", "rows_each", "first_ten_ms", "last_ten_ms")
print("\n| shape | kind | program | " + " | ".join(cols) + " |\n|" + "---|" * (3 + len(cols)))
for (s, k, n), v in got.items():
    if KILL: print("RESTART", s, k, n, "ms", sorted(r["restart_ms"] for r in v), "log MiB", [r["wal_mib"] for r in v])
    if len(set(sum((r["disk"] for r in v), []))) > 1: print("DISK CLASSES DIFFER", s, k, n, [r["disk"] for r in v])
    print(f"| {s} | {k} | {n} | " + " | ".join(f"{statistics.median(r[c] for r in v):g}" for c in cols) + " |")
print("END fails", fails); sys.exit(bool(fails))
