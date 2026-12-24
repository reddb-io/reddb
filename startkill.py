"""How long does a start take after a kill under load? usage: startkill.py <red> <name> <kills> <rows> <out>   options as update8.py"""
import urllib.error, json, multiprocessing as mp, os, random, re, shutil, signal, subprocess, sys, time, urllib.request
RED, NAME, KILLS, ROWS, OUT = sys.argv[1], sys.argv[2], float(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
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


def client(k, q):
    w = Wire(); rnd = random.Random(time.time_ns() + k); n = 0
    try:
        while True:
            row = rnd.randrange(ROWS); w.query(frame(f"UPDATE t SET {SET} WHERE id = {row}")); n += 1
    except (OSError, EOFError): q.put(n)
if __name__ == "__main__":
    srv, w = start()
    w.query(frame("SET CONFIG runtime.result_cache.enabled = false")); w.query(frame("CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT%s)" % (", a INT, b INT, c INT" if FOUR else ""))); [w.query(frame(f"CREATE INDEX t_{x} ON t ({x}) USING BTREE")) for x in "nabc" if FOUR]
    for s in range(0, ROWS, 500):
        w.query(frame("INSERT INTO t (id, n, pad%s) VALUES " % (", a, b, c" if FOUR else "") + ",".join(f"({i}, 0, '{'x' * 100}'{f', {i}, {i * 7 % ROWS}, {i % 1000}' if FOUR else ''})" for i in range(s, s + 500))))
        if (s + 500) % 100000 == 0: http("/checkpoint", b"{}")
    http("/checkpoint", b"{}"); srv.send_signal(signal.SIGTERM); srv.wait(300); srv, w = start(); time.sleep(5)
    sure = 0; low = high = 0
    for turn in range(int(KILLS)):
        begin = os.path.getsize(W + "/log"); q = mp.Queue(); ps = [mp.Process(target=client, args=(k, q)) for k in range(N)]; [p.start() for p in ps]
        time.sleep(25 + random.random() * 7); srv.kill(); srv.wait(); n = sum(q.get() for _ in ps); [p.join() for p in ps]
        log = open(W + "/log", errors="replace"); log.seek(begin); text = log.read(); held, late = text.count("checkpoint held writers"), text.count("wrote its pages while writers ran"); files = sizes()
        t = time.time(); srv, w = start(); took = round(time.time() - t, 1); low += n; high += n + N; have = [number(w, "SELECT COUNT(*) AS x FROM t"), number(w, "SELECT SUM(n) AS x FROM t")]; good = have[0] == ROWS and low <= have[1] <= high; low = high = have[1]
        print(f"SK {NAME} kill {turn} updates {n} saves {held} late {late} log {files[0]} MB start {took} s right {good} {have}", flush=True)
    srv.kill(); srv.wait(); shutil.rmtree(W, True)
