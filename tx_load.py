"""tx_load.py NAME=PROGRAM...   Transactions of two one-row UPDATEs (BEGIN, UPDATE, UPDATE, COMMIT) on a table of 1 million rows.
Each client changes rows of its own part, so no two of them meet. Server on 2 CPUs, 2 GiB. Loopback, made-up data, a fresh server per case.
Checks the sum at the end, and again after a kill."""
import collections, json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [a.split("=", 1) for a in sys.argv[1:]]
ROWS, SECONDS, WIRE, HTTP, CLIENTS = 1000000, 60, 45798, 45796, int(os.environ.get("CLIENTS", "48"))
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def quiet(): os.sched_setaffinity(0, {2, 3})
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def load(k):
    quiet(); w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, 8 * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def change(k, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []; part = ROWS // CLIENTS
    while time.time() < end:
        a, b = (k * part + r.randrange(part) for _ in range(2)); t = time.time()
        for s in ("BEGIN", f"UPDATE t SET n = n + 1 WHERE id = {a}", f"UPDATE t SET n = n + 1 WHERE id = {b}", "COMMIT"): w.query(frame(s))
        out.append((t, time.time()))
    q.put(out)
def written(p): return int(dict(l.split(": ") for l in open(f"/proc/{p}/io"))["write_bytes"])
def start(red, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info,reddb_server::storage::unified::store::checkpoint_slices=debug,reddb_server::storage::unified::store::impl_pages=debug"); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w, time.time() - t
        except (OSError, EOFError): time.sleep(.05)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def total(w): return int(re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t")))[1])
def few(v):
    v = sorted(v)
    return dict(count=len(v), p50=round(v[len(v) // 2], 1), p99=round(v[len(v) * 99 // 100], 1), most=round(v[-1], 1), total_s=round(sum(v) / 1e3, 1)) if v else dict(count=0)
def case(name, red):
    D = tempfile.mkdtemp(prefix="tx-", dir="/tmp"); p = None; many = []
    try:
        p, w, _ = start(red, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        many = [mp.Process(target=load, args=(k,)) for k in range(8)]; [x.start() for x in many]; [x.join() for x in many]; assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while True:
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        mark = os.path.getsize(D + "/log"); used = cpu(p.pid); disk = written(p.pid); q = mp.Queue(); begin = time.time(); end = begin + SECONDS
        many = [mp.Process(target=change, args=(k, end, q)) for k in range(CLIENTS)]; [x.start() for x in many]
        seen = [q.get(timeout=SECONDS + 300) for _ in many]; [x.join() for x in many]; used = cpu(p.pid) - used; disk = written(p.pid) - disk
        took = [(b - a) * 1e3 for out in seen for a, b in out]; answers = sorted(b for out in seen for _, b in out)
        found = total(w); text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:]).splitlines()
        copies = collections.Counter((re.search(r'reason="?([^"]*?)"? *(?:rows=|$|[a-z_]+=)', l) or [0, l[-160:]])[1] for l in text if "republishes a whole collection" in l)
        holds = [{k: int(v) for k, v in re.findall(r"\b(held_ms|collections_ms|bases_ms|indexes_ms)=(\d+)", l)} for l in text if "checkpoint held writers" in l]
        early = collections.Counter((re.search(r'reason="?([^"]*)', l) or [0, "?"])[1][:80] for l in text if "the slices of a delta end early" in l)
        p.kill(); p.wait(); p = None; p, w, again = start(red, D); kept = total(w)
        silent = sorted((round((y - x) * 1e3) for x, y in zip([begin] + answers, answers)), reverse=True)[:6]
        print("CASE", json.dumps(dict(program=name, clients=CLIENTS, right=found == 2 * len(took), right_after_a_kill=kept == 2 * len(took), start_s=round(again, 1), transactions_s=round(len(took) / SECONDS), ms=few(took), cpu_s=round(used, 1), written_mb=round(disk / 1e6), written_kb_each=round(disk / 1e3 / max(1, len(took)), 1), silent_ms=silent)), flush=True)
        print("  WHOLE COPIES", sum(copies.values()), json.dumps(copies.most_common(5)), "SLICES END EARLY", sum(early.values()), json.dumps(early.most_common(5)), "CHECKPOINTS", len(holds), flush=True)
        print("  HOLDS", json.dumps(few([h.get("held_ms", 0) for h in holds])), "longest", json.dumps(sorted(holds, key=lambda h: -h.get("held_ms", 0))[:4]), flush=True)
        return found == kept == 2 * len(took)
    except Exception as e:
        print("CASEFAIL", name, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for name, red in sides: good &= case(name, red)
sys.exit(not good)
