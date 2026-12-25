"""trial_updates.py NAME=PROGRAM[,ENV=VALUE...]...   One-row UPDATEs after a finished first save, 1 million rows, 4 clients, server on 2 CPUs, 2 GiB.
Loopback, made-up data, one fresh server per turn. Checks the sum before and after a kill."""
import json, multiprocessing as mp, threading, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[1:]]
ROWS, SECONDS, CLIENTS, WIRE, HTTP = 1000000, 40, 4, 45798, 45796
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
def update(k, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end: s = f"UPDATE t SET n = n + 1 WHERE id = {r.randrange(ROWS)}"; t = time.time(); w.query(frame(s)); out.append(time.time() - t)
    q.put(out)
def run(ps):
    for x in ps: x.start()
def start(red, extra, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info", **extra); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w, time.time() - t
        except (OSError, EOFError): time.sleep(.1)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def frames(p, passes, at):
    """Where every thread stands now: gdb stops the server for as long as it reads the symbols."""
    out = subprocess.run(["sudo", "gdb", "-p", str(p.pid), "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 45"], capture_output=True, text=True, timeout=120).stdout
    seen = {}
    for block in re.split(r"\nThread ", out)[1:]:
        names = [re.sub(r"<.*?>|::h[0-9a-f]{16}|\{.*?\}", "", m)[:110] for m in re.findall(r"^#\d+ +(?:0x[0-9a-f]+ in )?(.+?) \(", block, re.M)]
        own = [n for n in names if "reddb" in n or n.startswith("red::")]
        if own: seen.setdefault((tuple(names[:3]), tuple(own[:16])), []).append(block.split("\n")[0][:60])
    print(f"FRAMES pass={passes} after={at}s", flush=True)
    for (top, own), who in seen.items(): print("  ", len(who), who[0], "\n     top:", " < ".join(top), "\n     " + "\n     ".join(own), flush=True)
def watch(p, path, mark, done):
    f = open(path, errors="replace"); f.seek(mark); passes = 0
    while not done.is_set():
        line = f.readline()
        if not line: time.sleep(.01); continue
        if "TRIAL a pass begins" in line or "TRIAL the hold begins" in line:
            passes += 1
            if passes in (2, 4, 6):
                at = (.15, .6, 1.2)[passes // 2 - 1]; time.sleep(at)
                try: frames(p, passes, at)
                except Exception as e: print("no frames", repr(e)[:300], flush=True)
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
        done = threading.Event(); watcher = threading.Thread(target=watch, args=(p, D + '/log', mark, done)); watcher.start(); q = mp.Queue(); end = time.time() + SECONDS; many = [mp.Process(target=update, args=(k, end, q)) for k in range(CLIENTS)]; run(many); lat = sorted(x for _ in many for x in q.get(timeout=SECONDS + 300)); [x.join() for x in many]; done.set(); watcher.join()
        n = len(lat); wrote, used, rss, top = io(p.pid) - wrote, cpu(p.pid) - used, status(p.pid, "VmRSS"), status(p.pid, "VmHWM"); before = total(w)
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:]); held = [int(x) for x in re.findall(r"checkpoint held writers.*?held_ms=(\d+)", text)]
        late = [(int(a), int(b)) for a, b in re.findall(r"written_ms=(\d+) cut_ms=(\d+)", text)]; copies = len(re.findall("whole collection", text))
        cuts = [(int(r), int(o), int(k), round(float(m), 1), int(h), int(t)) for r, o, k, m, h, t in re.findall(r"rows=(\d+) left_out=(\d+) slices=(\d+) held_max_ms=([\d.]+) held_total_ms=(\d+) took_ms=(\d+)", text)]; early = re.findall(r"the slices of a delta end early.*|a reader ends the slices.*", text); phases = re.findall(r"checkpoint held writers.*", text)
        print(chr(10).join(l[:400] for l in early[:3] + phases[-2:]), flush=True)
        long = re.findall(r"TRIAL a long slice.*", text); print(f'{len(long)} long slices', chr(10).join(['']+[l[:420] for l in long[:60]]), flush=True); print(chr(10).join(l[:1500] for l in re.findall(r"off-lock volume delta checkpoint completed.*", text)[-2:]), flush=True); print(chr(10).join(l[:300] for l in re.findall(r"the slices of a delta end.*", text)[:12]), flush=True)
        p.kill(); p.wait(); p, w, again = start(red, extra, D); after = total(w)
        print("TRIAL", json.dumps(dict(turn=number, program=name, updates_per_s=round(n / SECONDS), wait_p50_ms=round(lat[n // 2] * 1e3, 2), wait_p99_ms=round(lat[n * 99 // 100] * 1e3, 1), wait_max_ms=round(lat[-1] * 1e3), kb_per_update=round(wrote / n / 1024, 1), cpu_us=round(used * 1e6 / n), checkpoints=len(held), held_ms_mean=round(sum(held) / max(1, len(held))), held_ms_max=max(held, default=0), late=late[:4], copies=copies, slices=cuts[-6:], slice_max_ms=max((c[3] for c in cuts), default=0), early=len(early), rss_mib=rss, peak_mib=top, load_s=round(loaded, 1), first_save_s=round(saved, 1), restart_s=round(again, 1), right=before == n and after == n)), flush=True)
        if number == 1: print("\n".join(l[:260] for l in open(D + "/log", errors="replace") if "TRIAL" in l), flush=True)
        return before == n and after == n
    except Exception as e:
        print("TRIALFAIL", number, name, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for number in range(1, 2):
    for name, (red, *extra) in sides if number % 2 else sides[::-1]: good &= turn(number, name, red, dict(x.split("=", 1) for x in extra))
sys.exit(not good)
