"""B-516: file size and speed of a table under steady updates. Linux only.
usage: b516.py <red> <arm> <minutes> <out.jsonl>
arm = calm|busy|burst|self|big [+hogs] [+gcoff] [+rest] [+restart] [+ckpt] [+liveckpt] [+256M]
self: 1,000 rows, 10 clients, 100 rows a statement, no pause.
big: 100,000 rows, 10 clients, 50 single-row updates a second each, calm machine.
ckpt: a CHECKPOINT every second for 3 minutes after the load. liveckpt: the same during the load.
The database folder is kept, so that old versions can be counted elsewhere."""
import json, os, re, shutil, signal, subprocess, sys, threading, time, urllib.error, urllib.request
RED, ARM, MIN, OUT = sys.argv[1], sys.argv[2].split("+"), float(sys.argv[3]), open(sys.argv[4], "a")
ROWS, RATE, P = {"big": 100000, "huge": 600000, "mid": 20000, "wal": 20000}.get(sys.argv[2].split("+")[0], 1000), 2.0, 55796
PAD = 4000 if sys.argv[2].startswith("wal") else 400
STEP = 500 if ROWS > 1000 else 100
num = lambda c, d: next((float(a[1:]) for a in ARM if re.fullmatch(c + r"[0-9.]+", a)), d)
PER_S, EVERY = num("r", 500), num("c", 0)   # +r100: 100 updates a second in all; +c5: a CHECKPOINT every 5 seconds
W = os.path.abspath("work" + os.environ.get("TAG", "")); D = os.path.join(W, "db"); shutil.rmtree(W, True); os.makedirs(D)
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb::checkpoint=debug"
mem = next((a for a in ARM if a.endswith("M")), None)
if mem: ENV["REDDB_MEMORY_BUDGET"] = str(int(mem[:-1]) << 20)

def http(port, path, body=None, timeout=300):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except Exception as e: return 0, repr(e)
def start(folder, port, *extra):
    log = open(os.path.join(W, f"{port}.log"), "ab")
    p = subprocess.Popen([RED, "server", "--path", os.path.join(folder, "data.rdb"), "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", "--workers", "4", *extra], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: raise SystemExit(f"server stopped: {p.returncode} " + open(log.name).read()[-2000:])
        if http(port, "/health", timeout=5)[0]: return p
        time.sleep(.25)
    raise SystemExit("server did not answer")
n = 0; lock = threading.Lock()
def q(s, port=P):
    global n
    with lock: n += 1; c = n
    return http(port, "/query", {"query": f"{s} -- c{c}"})
def must(s):
    a, b = q(s)
    if a != 200: raise SystemExit(f"{s[:80]}: {a} {b[:400]}")
    return b
def emit(**k): OUT.write(json.dumps(k) + "\n"); OUT.flush(); print(json.dumps(k), flush=True)
def files(folder):
    out = {}
    for r, _, fs in os.walk(folder):
        for f in fs:
            try: out[f] = out.get(f, 0) + os.path.getsize(os.path.join(r, f))
            except OSError: pass
    return out
def metrics():
    a, b = http(P, "/metrics", timeout=60); m = {}
    for l in b.splitlines():
        if l.startswith(("reddb_governor_", "reddb_resource_memory_")):
            k, v = l.rsplit(" ", 1); m[k.replace("reddb_", "")] = float(v)
    return m
def rss(p): return int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{p.pid}/status").read()).group(1)) >> 10

ROLE = ("--role", "primary") if "primary" in ARM else ()
srv = start(D, P, *ROLE); DR = os.path.join(W, "replica")
if "replica" in ARM: os.makedirs(DR); rep = start(DR, P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P + 1}")
if "gcoff" in ARM: must("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
must("CREATE TABLE t (id INT, n INT, pad TEXT)")
for s in range(0, ROWS, STEP): must("INSERT INTO t (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{'x' * PAD}')" for i in range(s, s + STEP)))
hogs = [subprocess.Popen([sys.executable, "-c", "while True: pass"]) for _ in range(2 * os.cpu_count())] if ARM[0] in ("busy", "burst") or "hogs" in ARM else []
if ARM[0] in ("big", "huge", "mid", "wal"): must("CREATE INDEX t_id ON t (id) USING HASH")
slow = []; done = 0; errs = {}; lat = []; stop = threading.Event()
def point(k):
    global done
    i = 0; nxt = time.monotonic()
    while not stop.is_set():
        nxt = max(nxt + 10 / PER_S, time.monotonic() - 1); time.sleep(max(0, nxt - time.monotonic()))
        i += 1; t = time.monotonic(); a, b = q(f"UPDATE t SET n = n + 1 WHERE id = {k * (ROWS // 10) + i * 37 % (ROWS // 10)}")
        d = time.monotonic() - t
        with lock:
            lat.append(d)
            if d > .004: slow.append((time.time() - d, d))
            if a == 200: done += 1
            else: errs[b[:300]] = errs.get(b[:300], 0) + 1
rlat = []
def reader():
    """Point reads next to the updates, 100 a second, each of another row (READS=1)."""
    i = 0; nxt = time.monotonic()
    while not stop.is_set():
        nxt = max(nxt + .01, time.monotonic() - 1); time.sleep(max(0, nxt - time.monotonic()))
        i += 1; t = time.monotonic(); a, b = q(f"SELECT n FROM t WHERE id = {i * 7919 % ROWS}")
        rlat.append(time.monotonic() - t)
        if a != 200: errs["read " + b[:200]] = errs.get("read " + b[:200], 0) + 1
def writer(k, total):
    if ARM[0] in ("big", "huge", "mid", "wal"): return point(k)
    global done
    nxt = time.monotonic(); step = ROWS // total
    while not stop.is_set():
        if ARM[0] != "self":
            nxt = max(nxt + 1 / RATE, time.monotonic() - 1); d = nxt - time.monotonic()
            if d > 0: time.sleep(d)
        t = time.monotonic(); a, b = q("UPDATE t SET n = n + 1" + (f" WHERE id >= {k*step} AND id < {(k+1)*step}" if total > 1 else ""))
        with lock:
            lat.append(time.monotonic() - t)
            if a == 200: done += step
            else: errs[b[:300]] = errs.get(b[:300], 0) + 1
total = 10 if ARM[0] in ("self", "big", "huge", "mid", "wal") else 1
ts = [threading.Thread(target=writer, args=(k, total), daemon=True) for k in range(total)] + ([threading.Thread(target=reader, daemon=True)] if os.environ.get("READS") else [])
t0 = time.monotonic(); shed = []; busy_stop = False
def watch():
    while not busy_stop:
        m = metrics(); shed.append((time.monotonic() - t0, m.get("governor_background_shed"), m.get("governor_psi_cpu_some_avg10"), {k: v for k, v in m.items() if k.startswith("governor_")} | {"mem_util": m.get("resource_memory_used_bytes", 0) / max(1, m.get("resource_memory_budget_bytes", 1)), "io_full": float(re.search(r"full avg10=([0-9.]+)", open("/proc/pressure/io").read()).group(1))})); time.sleep(2)
threading.Thread(target=watch, daemon=True).start()
def physical(port=P):
    b = json.loads(http(port, "/query", {"query": f"SHOW COLLECTIONS -- p{time.monotonic()}"})[1]); return next(x["values"]["entities"] for x in b["result"]["records"] if x["values"].get("name") == "t")
alllat = []
def sample(phase):
    global lat
    m = metrics(); f = files(D); l = sorted(lat); alllat.extend(lat if phase == "load" else []); lat = []; s = [x[1] for x in shed[-28:] if x[1] is not None]
    t = time.monotonic(); must("SELECT COUNT(*) AS c FROM t WHERE n >= 0"); sel = round((time.monotonic() - t) * 1e3)
    r = dict(physical=physical(), select_ms=sel, arm="+".join(ARM), phase=phase, min=round((time.monotonic() - t0) / 60, 1), row_updates=done, rss_mb=rss(srv), files_mb=round(sum(f.values()) / 1e6, 1),
        files={k: round(v / 1e6, 1) for k, v in sorted(f.items(), key=lambda x: -x[1])[:4]}, used_mb=round(m.get("resource_memory_used_bytes", 0) / 1e6, 1), budget_mb=round(m.get("resource_memory_budget_bytes", 0) / 1e6), denied=m.get("resource_memory_admissions_denied_total"),
        shed_share=round(sum(s) / len(s), 2) if s else None, psi_cpu=m.get("governor_psi_cpu_some_avg10"), over={n: round(sum(1 for x in shed[-28:] if (x[3].get(k) or 0) >= lim) / max(1, len(shed[-28:])), 2) for n, k, lim in (("cpu20", "governor_psi_cpu_some_avg10", 20), ("io25", "governor_psi_io_some_avg10", 25), ("mem10", "governor_psi_memory_some_avg10", 10), ("memfull5", "governor_psi_memory_full_avg10", 5), ("run2", "governor_host_runnable_tasks", 8), ("throt", "governor_cpu_throttled_ratio", 0.10), ("iofull10", "io_full", 10), ("mem85", "mem_util", 0.85))}, pool={re.sub(r'.*pool="?([^",}]*).*', r"\1", k): round(v / 1e6, 1) for k, v in m.items() if k.startswith("resource_memory_pool_used_bytes") and v > 5e6},
        ms_p50=round(l[len(l) // 2] * 1e3) if l else None, ms_max=round(l[-1] * 1e3) if l else None, errors=dict(list(errs.items())[:3]))
    if "replica" in ARM:
        try: r["replica"] = dict(physical=physical(P + 10), files={k: round(v / 1e6, 1) for k, v in sorted(files(DR).items(), key=lambda x: -x[1])[:2]}, rows=json.loads(http(P + 10, "/query", {"query": f"SELECT COUNT(*) AS c, SUM(n) AS s FROM t -- r{time.monotonic()}"})[1])["result"]["records"][0]["values"])
        except Exception as e: r["replica"] = repr(e)[:200]
    emit(**r)
sample("start"); t0 = time.monotonic(); [t.start() for t in ts]
cp = []
def ckpt():
    while not stop.is_set():
        t = time.monotonic(); a, b = http(P, "/checkpoint", {}); cp.append((a, time.monotonic() - t)); time.sleep(EVERY or 1)
if "liveckpt" in ARM or EVERY: threading.Thread(target=ckpt, daemon=True).start()
for i in range(1, int(MIN) + 1):
    time.sleep(max(0, t0 + 60 * i - time.monotonic()))
    if srv.poll() is not None: emit(arm="+".join(ARM), server_exit=srv.returncode); break
    sample("load")
    if ARM[0] == "wal" and "once" in ARM and i == 12:
        t = time.monotonic(); a, b = http(P, "/checkpoint", {}); print("one checkpoint", a, round(time.monotonic() - t, 1), "s"); sample("after one")
    if shutil.disk_usage(".").free < 4e9: print("disk nearly full, load stops"); break
    if ARM[0] == "burst" and i == 4: [h.kill() for h in hogs]
stop.set(); [t.join(60) for t in ts]; [h.kill() for h in hogs]
if "kill" in ARM:
    f = files(D); srv.kill(); srv.wait(); t = time.monotonic(); srv = start(D, P, *ROLE); print("killed with", {k: round(v / 1e6) for k, v in f.items() if v > 1e6}, "started again in", round(time.monotonic() - t, 1), "s"); sample("after kill")
if "restart" in ARM:
    srv.send_signal(signal.SIGTERM); srv.wait(120); srv = start(D, P, *ROLE)
if "ckpt" in ARM:
    c0 = 0
    for i in range(3):
        e = time.monotonic() + 60
        while time.monotonic() < e: a, b = http(P, "/checkpoint", {}); c0 += a == 200; time.sleep(1)
        sample("ckpt")
    print("checkpoints", c0, b[:200])
if "rest" in ARM or "restart" in ARM:
    for i in range(3): time.sleep(60); sample("rest")
def timed(sql):
    out = []
    for _ in range(3): t = time.monotonic(); must(sql); out.append(round((time.monotonic() - t) * 1e3, 1))
    return out
probe = dict(select_ms=timed("SELECT COUNT(*) AS c FROM t WHERE n >= 0"), update_one_ms=timed("UPDATE t SET n = n + 1 WHERE id = 5")); done += 3
c = json.loads(must("SELECT COUNT(*) AS c, SUM(n) AS s FROM t"))["result"]["records"][0]["values"]
phys = physical(); busy_stop = True; srv.send_signal(signal.SIGTERM); srv.wait(120)
f = files(D)
if rlat:
    rl = sorted(rlat); rp = lambda f: round(rl[min(len(rl) - 1, int(len(rl) * f))] * 1e3, 2)
    emit(arm="+".join(ARM), phase="reads", n=len(rl), p50=rp(.5), p90=rp(.9), p99=rp(.99), p999=rp(.999), max=rp(1), over_100ms=sum(x > .1 for x in rl), errors=errs)
al = sorted(alllat); pc = lambda f: round(al[min(len(al) - 1, int(len(al) * f))] * 1e3, 1) if al else None
emit(arm="+".join(ARM), wait_ms=dict(n=len(al), p50=pc(.5), p99=pc(.99), p999=pc(.999), p9999=pc(.9999), max=pc(1), over_1s=sum(x > 1 for x in al), over_500ms=sum(x > .5 for x in al), over_200ms=sum(x > .2 for x in al), over_100ms=sum(x > .1 for x in al), over_10ms=sum(x > .01 for x in al)), row_updates=done, physical=phys, **probe, checkpoints=[len(cp), sum(a != 200 for a, _ in cp), round(max([x for _, x in cp] or [0]) * 1e3)], after=c, correct=c["s"] == done and c["c"] == ROWS, exit=srv.returncode, files={k: round(v / 1e6, 1) for k, v in sorted(f.items(), key=lambda x: -x[1])[:4]})

# What the server itself says: checkpoints, and with the measuring patch every turn of the cleanup.
import glob
log = "\n".join(open(f, errors="replace").read() for f in [os.path.join(W, f"{P}.log"), *glob.glob(os.path.join(D, "reddb.log*"))])
log = re.sub(r"\x1b\[[0-9;]*m", "", log).splitlines()
cl = [l for l in log if "off-lock volume delta checkpoint completed" in l]
hold = [int(m.group(1)) for l in cl for m in [re.search(r'lock_hold_ms_last"?[=:]\s*(\d+)' , l)] if m]
print("CHECKPOINTS", len(cl), "lock_hold_ms", sorted(hold)[-10:], "median", sorted(hold)[len(hold) // 2] if hold else None)
short = lambda l: " ".join(re.findall(r"^\S+|(?:elapsed_ms|headroom_waits|headroom_wait_ms_max|lock_hold_ms_last|off_lock_aborted|waited_ms|rows|collection)=\S+", l))
for l in log:
    if l.startswith("B538"): print("CAUSE", l[:400])
    if re.search("checkpoint waited for scans|begins while a scan|copied|republish", l): print("EVENT", l[:260])
    m = re.search(r"elapsed_ms=(\d+)", l)
    if m and "off-lock volume delta" in l and int(m.group(1)) > 6000: print("LONGCP", short(l))
ph = []   # phases of one checkpoint: (time, elapsed ms, phase)
def flush(ph):
    if not ph or ph[-1][1] < 5000: return
    print("PHASES", ph[0][0], " ".join(f"{x[2]}={b[1] - x[1]}" for x, b in zip(ph, ph[1:]) if b[1] - x[1] >= 50), "total", ph[-1][1])
for l in log:
    m = re.search(r"^(\S+).*checkpoint progress.*phase=\"?([a-z_]+)\"?.*elapsed_ms=(\d+)", l)
    if not m: continue
    if ph and int(m.group(3)) < ph[-1][1]: flush(ph); ph = []
    ph.append((m.group(1), int(m.group(3)), m.group(2)))
flush(ph)
import datetime
for a, d in sorted((x for x in slow if x[1] > 5), key=lambda x: x[0]): print("WAIT5", datetime.datetime.fromtimestamp(a, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3], round(d, 2))
sl = [tuple(map(int, l.split()[1:7])) for l in log if l.startswith("B516 ")]   # end us, wait us, scan us, held us, rows
if sl:
    dist = lambda v: dict(n=len(v), p50=sorted(v)[len(v) // 2], p99=sorted(v)[int(len(v) * .99)], max=max(v)) if v else None
    lo, hi = min(x[0] for x in sl) / 1e6, max(x[0] for x in sl) / 1e6
    if len(sl[0]) > 5: print("COUNTING us", dist([x[5] for x in sl]), "share of the time held", round(sum(x[5] for x in sl) / max(1, sum(x[3] for x in sl)), 3))
    print("TURNS all", dist([x[3] for x in sl]), "removing", dist([x[3] for x in sl if x[4]]), "scan part", dist([x[2] for x in sl if x[4]]), "empty", dist([x[3] for x in sl if not x[4]]), "rows", sum(x[4] for x in sl), "held share", round(sum(x[3] for x in sl) / 1e6 / (hi - lo), 4))
    print("LONGEST turns, us (wait, scan, held, rows)", sorted([x[1:] for x in sl], key=lambda x: -x[2])[:8])
    import bisect
    iv = sorted((x[0] / 1e6 - x[3] / 1e6, x[0] / 1e6, x[4], x[3]) for x in sl); starts = [x[0] for x in iv]
    def hit(a, d, w):
        i = bisect.bisect_right(starts, a + d)
        return any(x[1] >= a and w(x) for x in iv[max(0, i - 200):i])
    for name, a, b in (("4-10ms", .004, .01), ("10-30ms", .01, .03), ("30-200ms", .03, .2), (">200ms", .2, 1e9)):
        g = [x for x in slow if a <= x[1] < b]
        print("SLOW", name, len(g), "overlap a removing turn", sum(hit(x[0], x[1], lambda y: y[2] > 0) for x in g), "overlap any turn", sum(hit(x[0], x[1], lambda y: True) for x in g), "overlap a turn held >4ms", sum(hit(x[0], x[1], lambda y: y[3] > 4000) for x in g))
