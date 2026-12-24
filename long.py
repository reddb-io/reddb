"""long.py SECONDS PASSES NAME=PROGRAM...   Why is one program faster? One-row UPDATE by key for a long time, and what the checkpoints do meanwhile.
100,000 rows (ROWS=n), 8 clients (CLIENTS=n), no POST /checkpoint: only the checkpoints that the server makes by itself (EVERY=s: one POST /checkpoint every s seconds as well).
Programs in turn, alternating order. Loopback, made-up data, Linux or Windows. PORT=16100.
Per pass: updates per second (whole time, and the last half), processor time per update, waits, the time in which no update was answered (steps of 50 ms),
bytes that the server wrote, size of the log and of the data at the end and at most, the memory of the server (VmRSS), and the server's own checkpoint counters (difference over the pass)."""
import bisect, sys; from pathlib import Path
seconds, passes, programs = float(sys.argv[1]), int(sys.argv[2]), [a.split("=", 1) for a in sys.argv[3:]]
sys.argv = ["commits.py", "speed"]; exec((Path(__file__).parent / "commits.py").read_text("utf8").split("def phase(")[0])
P = int(os.environ.get("PORT", "16100")); W = os.path.abspath("wlong"); ROWS = int(os.environ.get("ROWS", "100000")); CLIENTS = int(os.environ.get("CLIENTS", "8")); EVERY = float(os.environ.get("EVERY", "0"))
if os.name == "nt":
    import ctypes; from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True); k32.OpenProcess.restype = wintypes.HANDLE
    def used(p):
        h = wintypes.HANDLE(int(p._handle)); io = (ctypes.c_ulonglong * 6)(); t = [wintypes.FILETIME() for _ in range(4)]
        k32.GetProcessIoCounters(h, ctypes.byref(io)); k32.GetProcessTimes(h, *[ctypes.byref(x) for x in t]); return sum((x.dwHighDateTime << 32) + x.dwLowDateTime for x in t[2:]) / 1e7, io[4]
    def memory(p): return 0  # not measured on Windows
else:
    def memory(p): return int(next(l for l in open(f"/proc/{p.pid}/status") if l.startswith("VmRSS")).split()[1]) / 1024
    def used(p): return cpu(p), int(next(l for l in open(f"/proc/{p.pid}/io") if l.startswith("write_bytes")).split()[1])
def sizes():
    log = data = 0
    for d, _, fs in os.walk(W + "/a"):
        for f in fs:
            try: n = os.path.getsize(os.path.join(d, f))
            except OSError: continue
            if "wal" in f.lower() or "wal" in os.path.basename(d).lower(): log += n
            else: data += n
    return log, data
def counters():
    n = {}
    for l in http(P, "/metrics")[1].splitlines():
        if l.startswith("reddb_checkpoint_") and "_last" not in l: a, b = l.rsplit(" ", 1); n[a[17:]] = float(b)
    return n
table = {}
for turn in range(passes):
    for name, red in (programs if turn % 2 == 0 else programs[::-1]):
        shutil.rmtree(W, True); p = start(red, "a", P); c = Wire(P + 2); c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
        for s in range(0, ROWS, 500): c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i + 1}, 0, 'some text of row {i}')" for i in range(s, s + 500)))
        http(P, "/checkpoint", {}); http(P, "/checkpoint", {}); time.sleep(2)
        ends = [[] for _ in range(CLIENTS)]; waits = [[] for _ in range(CLIENTS)]; before, (cpu0, wrote0) = counters(), used(p); began = time.perf_counter(); stop = began + seconds; most = [0, 0, 0]; mem0 = memory(p); finished = []; manual = [0]
        def run(k):
            w = Wire(P + 2); i = 0
            while True:
                t = time.perf_counter()
                if t >= stop: return
                w.query(f"UPDATE t SET n = n + 1 WHERE id = {(i * CLIENTS + k) * 7919 % ROWS + 1}"); e = time.perf_counter(); ends[k].append(e); waits[k].append(e - t); i += 1
        def look():
            seen = before.get("volume_delta_completed_total", 0)
            while time.perf_counter() < stop:
                time.sleep(.25); s = sizes(); most[0] = max(most[0], s[0]); most[1] = max(most[1], s[1]); most[2] = max(most[2], memory(p)); now = counters().get("volume_delta_completed_total", 0)
                if now != seen: finished.append(round(time.perf_counter() - began, 1)); seen = now
        def save():
            while EVERY and time.perf_counter() < stop - 1: time.sleep(EVERY); manual[0] += http(P, "/checkpoint", {})[0] == 200
        ts = [threading.Thread(target=run, args=(k,)) for k in range(CLIENTS)] + [threading.Thread(target=look), threading.Thread(target=save)]; [t.start() for t in ts]; [t.join() for t in ts[:CLIENTS]]
        cpu1, wrote1 = used(p); mem1 = memory(p); [t.join() for t in ts[CLIENTS:]]; after = counters(); log, data = sizes(); allends = sorted(x for e in ends for x in e); allwaits = sorted(x for w in waits for x in w); n = len(allends); took = allends[-1] - began
        steps = int(took / .05); full = {int((x - began) / .05) for x in allends}; half = began + took / 2; at = lambda q: round(allwaits[min(n - 1, int(n * q))] * 1e3, 2)
        long = [w for w in allwaits if w > .02]
        r = dict(per_s=round(n / took), last_half_per_s=round((n - bisect.bisect(allends, half)) / (took / 2)), cpu_us=round((cpu1 - cpu0) / n * 1e6, 1), p50_ms=at(.5), p99_ms=at(.99), p999_ms=at(.999), longest_ms=round(allwaits[-1] * 1e3),
                 waits_above_20ms=len(long), share_of_time_in_them=round(sum(long) / CLIENTS / took, 3), seconds_without_an_answer=round((steps - len([s for s in full if s < steps])) * .05, 2), written_mb=round((wrote1 - wrote0) / 1e6), written_bytes_per_update=round((wrote1 - wrote0) / n), log_end_mb=round(log / 1e6, 1), log_most_mb=round(most[0] / 1e6, 1), data_end_mb=round(data / 1e6, 1), manual=manual[0], memory_begin_mb=round(mem0), memory_end_mb=round(mem1), memory_most_mb=round(most[2]))
        own = {k: round(v - before.get(k, 0), 1) for k, v in after.items() if v != before.get(k, 0) and "_max" not in k} | {k: v for k, v in after.items() if "_max" in k and v}
        got = must(P, "SELECT SUM(n) AS s FROM t")[0]["s"]; right = got == n; p.kill(); p.wait()
        print(json.dumps(dict(program=name, turn=turn, right=right, **r, finished_at=finished, counters=own)), flush=True); table.setdefault(name, []).append(r | {k: own.get(k, 0) for k in ("volume_delta_handoff_enqueued_total", "volume_delta_completed_total", "volume_delta_off_lock_prepared_total", "volume_delta_off_lock_consumed_total", "volume_delta_off_lock_aborted_total", "lock_holds_total", "lock_hold_ms_total")})
print("\nmiddle of the passes" + "".join(f"{name:>14}" for name in table))
for k in next(iter(table.values()))[0]: print(f"{k:44}" + "".join(f"{sorted(r[k] for r in rs)[len(rs) // 2]:14}" for rs in table.values()))
