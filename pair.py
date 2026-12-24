"""Compare file-backed document updates with equal work on one machine."""
import collections, json, os, random, re, statistics as st, subprocess, sys, time, tempfile, urllib.request
PROGRAMS = dict(a.split("=", 1) for a in sys.argv[1:])
WIRE, HTTP, ROWS = 55798, 55796, 100_000
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
PAD = "x" * 150
def start(red):
    log = open(os.path.join(W, "log"), "ab")
    p = subprocess.Popen([red, "server", "--path", os.path.join(W, "db", "data.rdb"), "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: raise SystemExit("server stopped: " + open(log.name).read()[-2000:])
        try: return p, Wire()
        except (OSError, EOFError): time.sleep(.25)
    raise SystemExit("server did not answer")

def doc(i): return "(" + json.dumps(dict(id=i, n=0, region=("eu", "us")[i % 2], tags=["a", f"g{i % 8}"], profile=dict(org=f"org{i % 50}", prefs=dict(theme="dark", level=i % 7)), note=PAD), separators=(",", ":")) + ")"
HEAD = "INSERT INTO d DOCUMENT VALUES "
def number(w, sql): return int(float(re.findall(r'"x":\s*(-?[0-9.e+]+)', w.query(frame(sql)).decode(errors="replace"))[-1]))
def cpu(p): f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

STAGES = (("one_insert", 1, 80_000, 10_000_000),
          ("eight_insert", 8, 220_000, 20_000_000),
          ("one_update", 1, 40_000, 30_000_000),
          ("eight_update", 8, 48, 40_000_000))

def keys(k, count, first):
    rnd = random.Random(first * 10 + k)
    return [rnd.randrange(ROWS) for _ in range(count)]

expected = collections.Counter(keys(0, 40_000, 30_000_000))
measured = [i for k in range(8) for i in keys(k, 6, 40_000_000)]
assert len(set(measured)) == 48

def verify(w, stage):
    have = [number(w, "SELECT COUNT(*) AS x FROM d"), number(w, "SELECT SUM(n) AS x FROM d")]
    want = [400_000, 40_000 + (0 if stage == "warm" else len(measured))]
    assert have == want, (stage, have, want)
    if stage != "warm":
        for key in measured:
            got = number(w, f"SELECT n AS x FROM d WHERE id = {key}")
            assert got == expected[key]+1, (stage, key, got, expected[key]+1)
    print("RIGHT", stage, have, "keys", len(measured) if stage != "warm" else 0, flush=True)

def metrics():
    out = {}
    try:
        for line in urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=15).read().decode().splitlines():
            if line.startswith("reddb_checkpoint_") and "{" not in line:
                key, value = line.rsplit(" ", 1)
                if key.endswith("_total"): out[key] = float(value)
    except (OSError, ValueError) as e:
        print("Optional metrics", repr(e))
    return out

def stage(p, label, clients, total, first):
    ready = Barrier(clients + 1, timeout=120)
    def work(k):
        conn = Wire()
        ids = keys(k, total//clients, first) if label.endswith("update") else None
        lat = []
        ready.wait()
        for i in range(total//clients):
            t = time.perf_counter()
            sql = f"UPDATE d SET n = n + 1 WHERE id = {ids[i]}" if ids else HEAD+doc(first+i*clients+k)
            conn.query(frame(sql))
            lat.append(time.perf_counter()-t)
        end = time.perf_counter()
        conn.s.close()
        return end, lat
    assert total % clients == 0
    m = metrics()
    with ThreadPoolExecutor(max_workers=clients) as ex:
        fs = [ex.submit(work, k) for k in range(clients)]
        c = cpu(p)
        start = time.perf_counter()
        ready.wait()
        got = [f.result() for f in fs]
        elapsed = max(t for t,_ in got) - start
        cost = cpu(p) - c
    lat = sorted(v for _,a in got for v in a)
    assert len(lat) == total
    changes = {k:v-m[k] for k,v in metrics().items() if k in m and v != m[k]}
    row = dict(program=name, turn=turn, stage=label, clients=clients, count=total,
               elapsed=round(elapsed,4), per_s=round(total/elapsed,4),
               cpu_us=round(cost*1e6/total,2), p50_ms=round(st.median(lat)*1000,2),
               p99_ms=round(lat[total*99//100]*1000,2), max_ms=round(lat[-1]*1000,2),
               checkpoints=changes)
    if label == "eight_update":
        row["per_client_ms"] = [[round(x*1000,2) for x in a] for _,a in got]
    print("RESULT", json.dumps(row), flush=True)

def stop(p, w):
    w.s.close()
    p.terminate()
    p.wait(timeout=180)
    assert p.returncode in (0,-15), p.returncode

for turn, name in enumerate(["fixed", "all", "all", "fixed"]):
    print("START", turn, name, flush=True)
    with tempfile.TemporaryDirectory(dir=os.getcwd(), prefix="doc-sample-") as W:
        os.mkdir(os.path.join(W, "db"))
        p, w = start(PROGRAMS[name])
        w.query(frame("SET CONFIG runtime.result_cache.enabled = false"))
        w.query(frame("CREATE DOCUMENT d"))
        w.query(frame("CREATE INDEX d_id ON d (id) USING HASH"))
        for i in range(0, ROWS, 500):
            w.query(frame(HEAD + ",".join(doc(j) for j in range(i, i+500))))
        time.sleep(10)
        for spec in STAGES:
            if spec[0] == "eight_update": verify(w, "warm")
            stage(p, *spec)
        verify(w, "live")
        stop(p, w)
        p, w = start(PROGRAMS[name])
        verify(w, "reopen")
        stop(p, w)
        print("PASS", turn, name, flush=True)
