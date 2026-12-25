"""slices_kill.py NEW OLD   Kill NEW in the middle of a pass, then open what is left with OLD, and with NEW killed again while it starts.
Loopback, made-up data. Every acknowledged UPDATE has to be there, once, in the table and in its index."""
import collections, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
NEW, OLD = sys.argv[1:3]
ROWS, CLIENTS, WIRE, HTTP, ROUNDS, LARGE, MANY = 200000, 8, 45798, 45796, 6, 2000, 2
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
TRIAL, KEPT = {}, []
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def load(k):
    w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, CLIENTS * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def update(k, q):
    r, done, last = random.Random(time.time() + k), collections.Counter(), None
    try:
        w = Wire(); w.s.settimeout(300)
        while True:
            last = r.randrange(k, ROWS, CLIENTS); w.query(frame(f"UPDATE t SET n = n + 1 WHERE id = {last}")); done[last] += 1; last = None
    except (OSError, EOFError): q.put((dict(done), last))
    except Exception as e: q.put((dict(done), repr(e)[:300]))
def ranges(k, q):
    r, done, last = random.Random(time.time() + k), collections.Counter(), None
    try:
        w = Wire(); w.s.settimeout(300)
        while True:
            s = r.randrange(0, ROWS - LARGE + 1, 1000); last = -s - 1; w.query(frame(f"UPDATE t SET n = n + 1 WHERE id >= {s} AND id < {s + LARGE}")); done.update(range(s, s + LARGE)); last = None
    except (OSError, EOFError): q.put((dict(done), last))
    except Exception as e: q.put((dict(done), repr(e)[:300]))
def spawn(red, extra, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info,reddb_server::storage::unified::store::checkpoint_slices=debug,reddb::storage::startup=debug", **extra); log = open(D + "/log", "ab")
    return subprocess.Popen([red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
def start(red, extra, D):
    p = spawn(red, extra, D); t = time.time()
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w
        except (OSError, EOFError): time.sleep(.05)
    ended = p.poll(); said = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()).splitlines()
    if p.poll() is None: p.kill()
    print("  NOSTART", red, "ended", ended, "after", round(time.time() - t, 2), "s", D, *[l[:700] for l in said[-25:]], sep="\n    ", flush=True); KEPT.append(D); print("   ", os.listdir(D), subprocess.run(["ss", "-tanp"], capture_output=True, text=True).stdout[-1500:], flush=True)
    raise RuntimeError("no start")
def one(w, sql):
    answer = w.query(frame(sql)); m = re.search(rb'"total":\s*(\d+)', answer); return int(m[1]) if m else 0
def save():
    t = time.time()
    while True:
        try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); return
        except urllib.error.HTTPError as e:
            if e.code != 503 or time.time() - t > 400: raise
def seen(w):
    sums = [one(w, f"SELECT SUM(n) AS total FROM t WHERE id >= {s} AND id < {s + 1000}") for s in range(0, ROWS, 1000)]
    return sums, [one(w, "SELECT COUNT(*) AS total FROM t")] + [one(w, f"SELECT COUNT(*) AS total FROM t WHERE n = {n}") for n in range(1, 6)]
def judge(what, found, done, lasts):
    low = [0] * (ROWS // 1000); high = list(low); values = collections.Counter(done.values())
    for i, n in done.items(): low[i // 1000] += n
    high = list(low)
    # A statement without an answer changed each of its rows or none.
    for i in lasts:
        if i >= 0: high[i // 1000] += 1
    few = [h - l for h, l in zip(high, low)]; many = [0] * len(low)
    for i in lasts:
        if i < 0:
            for b in range((-i - 1) // 1000, (-i - 1 + LARGE) // 1000): many[b] += 1
    bad = [(b, low[b], s, few[b], many[b]) for b, s in enumerate(found[0]) if s < low[b] or (s - low[b]) % 1000 > few[b] or (s - low[b]) // 1000 > many[b]]
    unsure = sum(1 if i >= 0 else LARGE for i in lasts)
    counts = found[1][0] == ROWS and all(abs(found[1][n] - values[n]) <= unsure for n in range(1, 6))
    print(f"  {what}: {sum(found[0])} of {sum(low)} to {sum(low) + unsure}, wrong ranges {bad[:5]}, counts {found[1]} right {counts}", flush=True); return not bad and counts
def turn(number):
    D = tempfile.mkdtemp(prefix="kill-", dir="/tmp"); p = None; many = []; good = True
    try:
        p, w = start(NEW, TRIAL, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)")); w.query(frame("CREATE INDEX t_n ON t (n)"))
        many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; [x.start() for x in many]; [x.join() for x in many]; assert all(x.exitcode == 0 for x in many); save()
        mark = os.path.getsize(D + "/log"); q = mp.Queue(); many = [mp.Process(target=update, args=(k, q)) for k in range(CLIENTS)] + [mp.Process(target=ranges, args=(k, q)) for k in range(MANY)]; [x.start() for x in many]
        begun, until = time.time(), time.time() + random.uniform(4, 15)
        def text(): f = open(D + "/log", errors="replace"); f.seek(mark); return f.read()
        def inside(): t = text(); return t.count("a pass of slices begins") > t.count("went into its base") + t.count("end early") + t.count("a reader ends")
        while time.time() < until or not inside():
            assert time.time() - begun < 120 and p.poll() is None, "never inside a pass"; time.sleep(.003)
        time.sleep(random.uniform(0, .05)); p.kill(); p.wait(); hit = inside(); parts = [q.get(timeout=60) for _ in many]; [x.join() for x in many]
        done, lasts = collections.Counter(), [last for _, last in parts if last is not None]; [done.update(d) for d, _ in parts]; assert all(isinstance(x, int) for x in lasts), lasts
        print(f"round {number}: killed after {time.time() - begun:.1f} s, inside a pass {hit}, passes {text().count('went into its base')}, acknowledged {sum(done.values())}, rows of large ones {[sum(d.values()) for d, _ in parts if d and max(d.values()) and len(d) >= LARGE and sum(d.values()) % LARGE == 0]}, without an answer {lasts}", flush=True)
        O = D + "-old"; shutil.copytree(D, O); found = {}
        for name, red, extra, where in (("v1.62.27", OLD, {}, O), ("killed while it starts", NEW, TRIAL, D)):
            if red is NEW:
                for _ in range(4): p = spawn(red, extra, where); time.sleep(random.uniform(.03, .6)); p.kill(); p.wait()
            p, w = start(red, extra, where); found[name] = seen(w); good &= judge(name, found[name], done, lasts)
            w.query(frame("UPDATE t SET n = n + 1 WHERE id < 20000")); save(); p.kill(); p.wait(); p, w = start(NEW, TRIAL, where)
            more = collections.Counter(done); more.update(range(20000)); good &= judge(name + ", saved, opened with slices", seen(w), more, lasts); p.kill(); p.wait()
        same = found["v1.62.27"] == found["killed while it starts"]; print("  both the same:", same, flush=True); return good and same, hit
    except Exception as e: print("KILLFAIL", number, repr(e)[:900], flush=True); return False, True
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        [shutil.rmtree(x, True) for x in (D, D + "-old") if not KEPT]
# A round whose kill came between two passes is checked too, and repeated.
right, inside = [], 0
while inside < ROUNDS and len(right) < 4 * ROUNDS and all(right):
    good, hit = turn(len(right) + 1); right.append(good); inside += hit
good = all(right) and inside >= ROUNDS
print("KILL", "all right" if good else right, "rounds", len(right), "inside a pass", inside); sys.exit(not good)
