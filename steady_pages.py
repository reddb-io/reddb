"""B-516, old and new program under full load: 4 clients update single rows, 4 insert single rows. Linux only.
usage: steady.py <red> <name> <seconds> <out.jsonl>
Prints rows per second, waits, disk writes, file size, and checks the sum before and after a kill."""
import json, multiprocessing as mp, os, re, shutil, signal, subprocess, sys, time
RED, NAME, SECS, OUT = sys.argv[1], sys.argv[2], float(sys.argv[3]), sys.argv[4]
WIRE, HTTP, ROWS, UP, INS = 55798, 55796, 100000, 4, 4
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
import load
from load import Wire, frame
W = os.path.abspath("steady-" + NAME); D = os.path.join(W, "db"); shutil.rmtree(W, True); os.makedirs(D)
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"RUST_LOG": "info,reddb::checkpoint=debug"} | ({"REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES": "1"} if NAME == "pages" else {})

def start():
    log = open(os.path.join(W, "log"), "ab")
    p = subprocess.Popen([RED, "server", "--path", os.path.join(D, "data.rdb"), "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: raise SystemExit("server stopped: " + open(log.name).read()[-2000:])
        try: return p, Wire()
        except (OSError, EOFError): time.sleep(.25)
    raise SystemExit("server did not answer")
def number(w, sql):
    b = w.query(frame(sql)).decode(errors="replace"); return int(float(re.findall(r'"x":\s*(-?[0-9.e+]+)', b)[-1]))
def totals(w): return number(w, "SELECT COUNT(*) AS x FROM t"), number(w, "SELECT SUM(n) AS x FROM t")
def size(): return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(D) for f in fs)
def io(p): return int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{p.pid}/io").read(), re.M).group(1))
def cpu(p): f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")

def client(k, ready, go, q):
    w = Wire(); out = []; bad = {}; i = 0; pad = "x" * 200; ready.release(); go.wait(); end = time.time() + SECS
    while True:
        t = time.time()
        if t >= end: break
        i += 1
        s = f"UPDATE t SET n = n + 1 WHERE id = {(i * UP + k) * 7919 % ROWS}" if k < UP else f"INSERT INTO t (id, n, pad) VALUES ({ROWS + i * INS + k - UP}, 0, '{pad}')"
        try: w.query(frame(s)); out.append((t, time.time() - t))
        except RuntimeError as e: bad[str(e)[:200]] = bad.get(str(e)[:200], 0) + 1
    q.put((k, out, bad))

def waits(v):
    v = sorted(v); n = len(v); p = lambda f: round(v[min(n - 1, int(n * f))] * 1e3, 2)
    return dict(p50=p(.5), p99=p(.99), p999=p(.999), max=p(1), over_500ms=sum(x > .5 for x in v))

if __name__ == "__main__":
    srv, w = start()
    w.query(frame("SET CONFIG runtime.result_cache.enabled = false")); w.query(frame("CREATE TABLE t (id INT, n INT, pad TEXT)"))
    for s in range(0, ROWS, 500): w.query(frame("INSERT INTO t (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{'x' * 200}')" for i in range(s, s + 500))))
    w.query(frame("CREATE INDEX t_id ON t (id) USING HASH"))
    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue()
    ps = [mp.Process(target=client, args=(k, ready, go, q)) for k in range(UP + INS)]
    for p in ps: p.start()
    for p in ps: ready.acquire()
    w0, c0, sizes = io(srv), cpu(srv), [size()]; go.set(); t0 = time.time()
    while time.time() < t0 + SECS: time.sleep(max(0, min(20, t0 + SECS - time.time()))); sizes.append(size())
    w1, c1 = io(srv), cpu(srv)
    got = [q.get() for _ in ps]; [p.join() for p in ps]
    r = dict(name=NAME, seconds=SECS)
    for kind, pick in (("updates", lambda k: k < UP), ("inserts", lambda k: k >= UP)):
        x = [y for k, o, _ in got if pick(k) for y in o]; half = t0 + SECS / 2
        r[kind] = dict(n=len(x), per_s=round(len(x) / SECS), per_s_first_half=round(sum(t < half for t, _ in x) * 2 / SECS), per_s_second_half=round(sum(t >= half for t, _ in x) * 2 / SECS), wait_ms=waits([d for _, d in x]))
    n = r["updates"]["n"] + r["inserts"]["n"]; bad = {}
    for _, _, b in got:
        for m, c in b.items(): bad[m] = bad.get(m, 0) + c
    def scan(): t = time.time(); w.query(frame("SELECT COUNT(*) AS x FROM t WHERE n >= 0")); return round((time.time() - t) * 1e3)
    r |= dict(rows_per_s=round(n / SECS), all_wait_ms=waits([d for _, o, _ in got for _, d in o]), errors=bad, write_mb=round((w1 - w0) / 1e6), write_bytes_per_row=round((w1 - w0) / n), cpu_us_per_row=round((c1 - c0) * 1e6 / n, 1), files_mb=[round(s / 1e6) for s in sizes], scan_ms=[scan() for _ in range(3)])
    want = [ROWS + r["inserts"]["n"], r["updates"]["n"]]; r["right"] = list(totals(w)) == want
    time.sleep(60); r["files_mb_after_60_s"] = round(size() / 1e6); r["scan_ms_after_60_s"] = [scan() for _ in range(3)]
    srv.kill(); srv.wait(); t = time.time(); srv, w = start(); r["start_after_kill_s"] = round(time.time() - t, 1); r["right_after_kill"] = list(totals(w)) == want
    srv.send_signal(signal.SIGTERM); srv.wait(120)
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(os.path.join(W, "log"), errors="replace").read())
    hold = sorted(int(x) for x in re.findall(r"lock_hold_ms_last\"?[=:]\s*(\d+)", log)); r["checkpoints"] = dict(n=len(hold), held_ms_median=hold[len(hold) // 2] if hold else None, held_ms_max=hold[-1] if hold else None, held_ms_sum=sum(hold))
    open(OUT, "a").write(json.dumps(r) + "\n"); print("STEADY " + json.dumps(r), flush=True); shutil.rmtree(W, True)
