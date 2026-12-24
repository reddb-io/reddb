"""pace.py UPDATES PER_SECOND IDLE_SECONDS PASSES NAME=PROGRAM...   Memory and disk after the SAME number of one-row UPDATEs at the same pace.
100,000 rows (ROWS=n), 8 clients (CLIENTS=n), no POST /checkpoint: only the checkpoints that the server makes by itself.
Programs in turn, alternating order. Linux, loopback, made-up data. PORT=16100.
A client that is late catches up, so every pass makes exactly UPDATES updates; `took_s` says how long it really took.
Per pass, memory (VmRSS, and RssAnon = without mapped files) and the size of the data folder: before the load, at the end of the load, after IDLE_SECONDS without load,
after a normal stop (SIGTERM), and after the next start. Every 30 s one line of the way there (`path`: second, VmRSS, folder), so growth over time is visible."""
import signal, sys; from pathlib import Path
updates, pace, idle, passes, programs = int(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3]), int(sys.argv[4]), [a.split("=", 1) for a in sys.argv[5:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split("def phase(")[0])
P = int(os.environ.get("PORT", "16100")); W = os.path.abspath("wpace"); ROWS = int(os.environ.get("ROWS", "100000")); CLIENTS = int(os.environ.get("CLIENTS", "8"))

def memory(p):
    n = {l.split(":")[0]: int(l.split()[1]) / 1024 for l in open(f"/proc/{p.pid}/status") if l.startswith(("VmRSS", "RssAnon"))}
    return round(n["VmRSS"]), round(n["RssAnon"])

def files():
    n = {}
    for d, _, fs in os.walk(W + "/a"):
        for f in fs:
            try: s = os.stat(os.path.join(d, f))
            except OSError: continue
            n[os.path.relpath(os.path.join(d, f), W + "/a")] = (s.st_size, s.st_blocks * 512)
    return n

def folder():
    f = files(); return round(sum(a for a, _ in f.values()) / 1e6, 1), round(sum(b for _, b in f.values()) / 1e6, 1)

def pools(when):
    n = {}
    for l in http(P, "/metrics")[1].splitlines():
        if l.startswith("reddb_") and not l.startswith("reddb_checkpoint") and any(w in l.split(" ")[0] for w in ("bytes", "entries", "page_cache", "storage_pages", "budget")):
            a, b = l.rsplit(" ", 1); b = float(b)
            if b >= 1e6 or ("bytes" not in a and b): n[a[6:]] = round(b / 1e6, 1) if "bytes" in a else b
    print("POOLS", when, json.dumps(n), flush=True)

def largest(): return {k: round(a / 1e6, 1) for k, (a, _) in sorted(files().items(), key=lambda x: -x[1][0])[:4]}

def counters():
    n = {}
    for l in http(P, "/metrics")[1].splitlines():
        if l.startswith("reddb_checkpoint_volume_delta_") and "{" not in l: a, b = l.rsplit(" ", 1); n[a[30:]] = float(b)
    return n

table = {}
for turn in range(passes):
    for name, red in (programs if turn % 2 == 0 else programs[::-1]):
        shutil.rmtree(W, True); p = start(red, "a", P); c = Wire(P + 2); c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
        for s in range(0, ROWS, 500): c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i + 1}, 0, 'some text of row {i}')" for i in range(s, s + 500)))
        http(P, "/checkpoint", {}); http(P, "/checkpoint", {}); time.sleep(2)
        r = {}
        def note(when):
            m, d = memory(p), folder(); r[f"memory_{when}_mb"], r[f"anon_{when}_mb"] = m; r[f"folder_{when}_mb"], r[f"used_blocks_{when}_mb"] = d
        note("before"); own0 = counters(); cpu0 = cpu(p); began = time.perf_counter(); running = [True]; most = [0, 0, 0]; path = []; errors = []
        def run(k):
            w = Wire(P + 2)
            try:
                for i in range(updates // CLIENTS):
                    due = began + (i * CLIENTS + k) / pace; now = time.perf_counter()
                    if due > now: time.sleep(due - now)
                    w.query(f"UPDATE t SET n = n + 1 WHERE id = {(i * CLIENTS + k) * 7919 % ROWS + 1}")
            except Exception as e: errors.append(repr(e)[:200])
        def look():
            last = 0
            while running[0]:
                time.sleep(.5); m = memory(p); f = folder()[0]; most[0] = max(most[0], m[0]); most[1] = max(most[1], m[1]); most[2] = max(most[2], f); t = time.perf_counter() - began
                if t - last >= 30: path.append([round(t), m[0], f]); last = t
        ts = [threading.Thread(target=run, args=(k,)) for k in range(CLIENTS)]; watch = threading.Thread(target=look); watch.start(); [t.start() for t in ts]; [t.join() for t in ts]
        r["took_s"] = round(time.perf_counter() - began, 1); r["cpu_us_per_update"] = round((cpu(p) - cpu0) / updates * 1e6, 1); note("end"); pools(name + " end"); own = {k: v - own0.get(k, 0) for k, v in counters().items()}
        r["largest_end"] = largest(); time.sleep(idle); note("idle"); pools(name + " idle"); running[0] = False; watch.join(); r["memory_most_mb"], r["anon_most_mb"], r["folder_most_mb"] = most
        got = must(P, "SELECT SUM(n) AS s FROM t")[0]["s"]
        t = time.perf_counter(); p.send_signal(signal.SIGTERM)
        try: p.wait(180); r["stop_s"] = round(time.perf_counter() - t, 1)
        except subprocess.TimeoutExpired: r["stop_s"] = -1; p.kill(); p.wait()
        r["folder_stopped_mb"], r["used_blocks_stopped_mb"] = folder(); r["largest_stopped"] = largest()
        p = start(red, "a", P); again = must(P, "SELECT SUM(n) AS s FROM t")[0]["s"]; time.sleep(5); note("restarted"); p.kill(); p.wait()
        right = not errors and got == updates // CLIENTS * CLIENTS == again
        print(json.dumps(dict(program=name, turn=turn, right=right, errors=errors[:2], checkpoints=own.get("completed_total", 0), **r, path=path)), flush=True); table.setdefault(name, []).append(r)
print("\nmiddle of the passes" + "".join(f"{name:>14}" for name in table))
for k in next(iter(table.values()))[0]:
    if not k.startswith("largest"): print(f"{k:32}" + "".join(f"{sorted(r[k] for r in rs)[len(rs) // 2]:14}" for rs in table.values()))
