"""8 clients update single rows by primary key, for a long time. What do the checkpoints do meanwhile? Linux only.
usage: update8.py <red> <name> <seconds> <rows> <out.jsonl>     MODE=random (default) | walk"""
import urllib.error, json, multiprocessing as mp, os, random, re, shutil, signal, subprocess, sys, time, urllib.request
RED, NAME, SECS, ROWS, OUT = sys.argv[1], sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
WIRE, HTTP, N, WALK = 55798, 55796, int(os.environ.get("CLIENTS", "8")), os.environ.get("MODE") == "walk"; SPAN = int(os.environ.get("SPAN", "1"))
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
import load
from load import Wire, frame
W = os.path.abspath("u8-" + NAME); D = os.path.join(W, "db"); shutil.rmtree(W, True); os.makedirs(D)
ENV = {k: v for k, v in os.environ.items() if not k.startswith("RED_") and (not k.startswith("REDDB_") or k in ("REDDB_MEMORY_BUDGET", "REDDB_DURABILITY") and v)} | {"RUST_LOG": "info,reddb::checkpoint=debug,reddb_server::storage::unified::store=debug"}

CPUS = os.environ.get("CPUS"); FOUR = os.environ.get("INDEXES") == "4"  # four BTREE indexes, all changed by every UPDATE
SET = "n = n + 1" + (", a = a + 1, b = b + 1, c = c + 1" if FOUR else "")
def start():
    log = open(os.path.join(W, "log"), "ab")
    p = subprocess.Popen((["taskset", "-c", CPUS] if CPUS else []) + [RED, "server", "--path", os.path.join(D, "data.rdb"), "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: raise SystemExit("server stopped: " + open(log.name).read()[-2000:])
        try: return p, Wire()
        except (OSError, EOFError): time.sleep(.25)
    raise SystemExit("server did not answer")
def http(path, data=None):
    try: return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}{path}", data=data, headers={"content-type": "application/json"}), timeout=600).read().decode()
    except urllib.error.HTTPError as e: raise SystemExit("HTTP %s %s %s\n%s" % (e.code, path, e.read()[:500], "\n".join(open(os.path.join(W, "log"), errors="replace").read().splitlines()[-60:])))
def number(w, sql): return int(float(re.findall(r'"x":\s*(-?[0-9.e+]+)', w.query(frame(sql)).decode(errors="replace"))[-1]))
def disk(): return sum(int(l.split()[9]) * 512 for l in open("/proc/diskstats") if re.match(r"(sd[a-z]|nvme\d+n\d+|vd[a-z])$", l.split()[2]))
def io(p): return int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{p.pid}/io").read(), re.M).group(1))
def rio(p): return int(re.search(r"^rchar: (\d+)", open(f"/proc/{p.pid}/io").read(), re.M).group(1))
def rss(p): return round(int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{p.pid}/status").read()).group(1)) / 1024)
def cpu(p): f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def sizes():
    log = data = 0
    for r, _, fs in os.walk(D):
        for f in fs:
            try: n = os.path.getsize(os.path.join(r, f))
            except OSError: continue
            if "wal" in os.path.join(r, f)[len(D):].lower(): log += n
            else: data += n
    return round(log / 1e6, 1), round(data / 1e6, 1)
def counters(): return {a[17:]: float(b) for l in http("/metrics").splitlines() if l.startswith("reddb_checkpoint_") for a, b in [l.rsplit(" ", 1)]}

def client(k, ready, go, q):
    w = Wire(); out = []; bad = {}; i = 0; rnd = random.Random(k); ready.release(); go.wait(); end = time.time() + SECS
    while True:
        t = time.time()
        if t >= end: break
        i += 1; row = (i * N + k) * 7919 % ROWS if WALK else rnd.randrange(ROWS)
        try: row = min(row, ROWS - SPAN); w.query(frame(f"UPDATE t SET {SET} WHERE id = {row}" if SPAN == 1 else f"UPDATE t SET {SET} WHERE id >= {row} AND id < {row + SPAN}")); out.append((t, time.time() - t))
        except RuntimeError as e: bad[str(e)[:200]] = bad.get(str(e)[:200], 0) + 1
    q.put((out, bad))

if __name__ == "__main__":
    srv, w = start()
    w.query(frame("SET CONFIG runtime.result_cache.enabled = false")); w.query(frame("CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT%s)" % (", a INT, b INT, c INT" if FOUR else ""))); [w.query(frame(f"CREATE INDEX t_{x} ON t ({x}) USING BTREE")) for x in "nabc" if FOUR]
    for s in range(0, ROWS, 500):
        w.query(frame("INSERT INTO t (id, n, pad%s) VALUES " % (", a, b, c" if FOUR else "") + ",".join(f"({i}, 0, '{'x' * 100}'{f', {i}, {i * 7 % ROWS}, {i % 1000}' if FOUR else ''})" for i in range(s, s + 500))))
        if (s + 500) % 100000 == 0: http("/checkpoint", b"{}")
    http("/checkpoint", b"{}"); srv.send_signal(signal.SIGTERM); srv.wait(300); srv, w = start(); time.sleep(5)
    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue()
    ps = [mp.Process(target=client, args=(k, ready, go, q)) for k in range(N)]
    for p in ps: p.start()
    for p in ps: ready.acquire()
    d0 = disk(); before, w0, r0, c0, begin = counters(), io(srv), rio(srv), cpu(srv), os.path.getsize(os.path.join(W, "log")); memory, files = [rss(srv)], [sizes()]; go.set(); t0 = time.time(); probe = os.environ.get("PROBE") and subprocess.Popen(["bash", os.environ["PROBE"], str(srv.pid)])
    while time.time() < t0 + SECS: time.sleep(max(0, min(30, t0 + SECS - time.time()))); memory.append(rss(srv)); files.append(sizes())
    probe and probe.wait(); d1 = disk(); w1, r1, c1 = io(srv), rio(srv), cpu(srv); got = [q.get() for _ in ps]; [p.join() for p in ps]; after = counters()
    x = [y for o, _ in got for y in o]; n = len(x); v = sorted(d for _, d in x); at = lambda f: round(v[min(n - 1, int(n * f))] * 1e3, 2); part = SECS / 5
    json.dump([o for o in x if o[0] > t0 + SECS - 60], open("ops.json", "w")); ends = {int((t + d - t0) / .05) for t, d in x}; steps = int(SECS / .05); bad = {}
    for _, b in got:
        for m, c in b.items(): bad[m] = bad.get(m, 0) + c
    r = dict(name=NAME, rows=ROWS, seconds=SECS, walk=WALK, span=SPAN, per_s=round(n / SECS), per_s_by_fifth=[round(sum(k * part <= t - t0 < (k + 1) * part for t, _ in x) / part) for k in range(5)], wait_ms=dict(p50=at(.5), p99=at(.99), p999=at(.999), max=at(1)),
             longest_at={str(s): round(m * 1e3) for s, m in sorted(sorted(({int(t - t0): 0 for t, _ in x} | {k: m for m, k in sorted((d, int(t - t0)) for t, d in x)}).items(), key=lambda p: -p[1])[:12])}, waits_over_600ms=sum(d > .6 for d in v), share_in_waits_over_20ms=round(sum(d for d in v if d > .02) / N / SECS, 3), seconds_without_an_answer=round((steps - len([s for s in ends if 0 <= s < steps])) * .05, 1), cpu_us=round((c1 - c0) * 1e6 / n, 1), write_bytes=round((w1 - w0) / n), disk_bytes=round((d1 - d0) / n), read_bytes=round((r1 - r0) / n), rss_mb=memory, log_mb=[a for a, _ in files], data_mb=[b for _, b in files], errors=bad)
    log = open(os.path.join(W, "log"), errors="replace"); log.seek(begin); text = re.sub(r"\x1b\[[0-9;]*m", "", log.read()); phases = {}
    for line, keys in (("logged the pages a checkpoint will change", "logged_pages logged_ms"), ("wrote its pages while writers ran", "written_ms cut_ms"), ("checkpoint held writers", "held_ms wal_sync_ms collections_ms catalog_ms indexes_ms publication_ms wal_truncation_ms bases_ms"), ("checkpoint applied cold delta", "held_ms validate_ms data_ms postings_ms posting_changes posting_inserts posting_removes posting_insert_us posting_remove_us"), ("prepared off-lock sparse cold delta", "rows verify_ms probe_ms"), ("checkpoint publication", "retired_ms proofs_ms resume_ms catalog_switch_ms release_ms"), ("checkpoint catalog barriers", "prepare_ms sync_ms publish_ms")):
        ls = [l for l in text.splitlines() if line in l]; p = phases[line] = dict(n=len(ls))
        for k in keys.split():
            z = sorted(int(m) for l in ls for m in re.findall(rf"\b{k}=(\d+)", l))
            if z: p[k] = dict(sum=sum(z), median=z[len(z) // 2], max=z[-1])
    r["phases"] = phases; r["reasons"] = {}
    for m in re.findall(r'(?:reason|refus\w*)="([^"]+)"', text): r["reasons"][m] = r["reasons"].get(m, 0) + 1
    r["warnings"] = sum(" WARN " in l or " ERROR " in l for l in text.splitlines())
    r["counters"] = {k: round(b - before.get(k, 0), 1) for k, b in after.items() if ("_total" in k) and b != before.get(k, 0)}
    want = [ROWS, n * SPAN]; total = lambda c: [number(c, "SELECT COUNT(*) AS x FROM t"), number(c, "SELECT SUM(n) AS x FROM t")]
    r["right"] = total(w) == want; srv.kill(); srv.wait(); t = time.time(); srv, w = start(); r["start_after_kill_s"] = round(time.time() - t, 1); r["right_after_kill"] = total(w) == want; srv.kill(); srv.wait()
    open(OUT, "a").write(json.dumps(r) + "\n"); print("U8 " + json.dumps(r), flush=True); os.environ.get("PROBE") and subprocess.run([sys.executable, "timeline.py", NAME, "30"]); shutil.rmtree(W, True)
