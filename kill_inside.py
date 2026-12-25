"""kill_inside.py ROUNDS MAKER=path NAME=path...   Kill MAKER between the first page change of a save and its publication, then open copies with every program.
Only rounds whose log shows that count; it goes on until ROUNDS of them are done or the time is over.
Loopback, made-up data. One-row and large UPDATEs run until the kill. Each program gets a fresh copy; every acknowledged change has to be there."""
import collections, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
ROUNDS = int(sys.argv[1]); PROGRAMS = dict(a.split("=", 1) for a in sys.argv[2:]); MAKER = next(iter(PROGRAMS))
ROWS, CLIENTS, WIRE, HTTP, LARGE, MANY, KEEP = 200000, 8, 45798, 45796, 2000, 2, 3
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def load(k):
    w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, CLIENTS * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def update(k, q, rows):
    r, done, last = random.Random(time.time() + k), collections.Counter(), None
    try:
        w = Wire(); w.s.settimeout(300)
        while True:
            s = r.randrange(0, ROWS - rows + 1, 1000 if rows > 1 else 1); last = (s, rows)
            w.query(frame(f"UPDATE t SET n = n + 1 WHERE id >= {s} AND id < {s + rows}" if rows > 1 else f"UPDATE t SET n = n + 1 WHERE id = {s}")); done.update(range(s, s + rows)); last = None
    except (OSError, EOFError): q.put((dict(done), last))
    except Exception as e: q.put((dict(done), repr(e)[:300]))
def spawn(red, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info,reddb::checkpoint=debug,reddb_server::storage::unified::store::impl_pages=debug,reddb_server::storage::unified::store::checkpoint_slices=debug"); log = open(D + "/log", "ab")
    return subprocess.Popen([red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
def text(D, mark=0):
    with open(D + "/log", errors="replace") as f: f.seek(mark); return re.sub(r"\x1b\[[0-9;]*m", "", f.read())
def start(red, D):
    p, t = spawn(red, D), time.time()
    while time.time() - t < 200 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w
        except (OSError, EOFError): time.sleep(.05)
    ended = p.poll(); p.kill(); p.wait(); return ended, None
def one(w, sql):
    answer = w.query(frame(sql)); m = re.search(rb'"total":\s*(\d+)', answer); return int(m[1]) if m else 0
def save():
    t = time.time()
    while True:
        try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); return
        except urllib.error.HTTPError as e:
            if e.code != 503 or time.time() - t > 400: raise
def wrong(w, done, lasts):
    """Changes that are missing or too many. A statement without an answer changed each of its rows or none."""
    low, few, many = collections.Counter(), collections.Counter(), collections.Counter()
    for i, n in done.items(): low[i // 1000] += n
    for s, rows in lasts:
        if rows == 1: few[s // 1000] += 1
        else:
            for b in range(s // 1000, (s + rows) // 1000): many[b] += 1
    bad = []
    if one(w, "SELECT COUNT(*) AS total FROM t") != ROWS: bad.append("rows")
    for b in random.sample(range(ROWS // 1000), 40):
        over = one(w, f"SELECT SUM(n) AS total FROM t WHERE id >= {b * 1000} AND id < {b * 1000 + 1000}") - low[b]
        if over < 0 or over % 1000 > few[b] or over // 1000 > many[b]: bad.append((b, low[b], over, few[b], many[b]))
    total = one(w, "SELECT SUM(n) AS total FROM t") - sum(low.values())
    if not 0 <= total <= sum(rows for _, rows in lasts): bad.append(("sum", total))
    return bad
MARK = re.compile(r'checkpoint phase (started|ended).*?phase="?([a-z_]+)')
def open_epoch(log):
    """True from the moment a save may change pages until it is published."""
    inside = False
    for how, phase in MARK.findall(log):
        if (how, phase) == ("started", "visibility_and_tree_locks"): inside = True
        elif (how, phase) == ("ended", "publish"): inside = False
    return inside
def wait_until(D, mark, state, limit):
    end = time.time() + limit
    while time.time() < end:
        if open_epoch(text(D, mark)) == state: return True
        time.sleep(.004)
    return False
def turn(number, results):
    D = tempfile.mkdtemp(prefix="kill-", dir="/tmp"); p, many, failed = None, [], False
    try:
        p, w = start(PROGRAMS[MAKER], D); assert w, text(D)[-900:]
        w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)")); w.query(frame("CREATE INDEX t_n ON t (n)"))
        many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; [x.start() for x in many]; [x.join() for x in many]; assert all(x.exitcode == 0 for x in many); save()
        q = mp.Queue(); many = [mp.Process(target=update, args=(k, q, 1)) for k in range(CLIENTS)] + [mp.Process(target=update, args=(k, q, LARGE)) for k in range(MANY)]; [x.start() for x in many]
        time.sleep(random.uniform(1, 5)); lengths = []
        def ask(): x = mp.Process(target=save); x.start(); return x
        for _ in range(2):
            mark = os.path.getsize(D + "/log"); x = ask()
            if wait_until(D, mark, True, 60): t = time.time(); wait_until(D, mark, False, 120); lengths.append(time.time() - t)
            x.join(120); x.kill(); time.sleep(random.uniform(.5, 2))
        mark = os.path.getsize(D + "/log"); saver = ask(); many_and = [saver]; seen = wait_until(D, mark, True, 60)
        time.sleep(random.uniform(0, max(lengths or [.2]))); p.kill(); p.wait(); p = None; [x.kill() for x in many_and]
        inside = seen and open_epoch(text(D, mark))
        parts = [q.get(timeout=60) for _ in many]; [x.join() for x in many]
        done, lasts = collections.Counter(), [last for _, last in parts if last is not None]; [done.update(d) for d, _ in parts]; assert all(isinstance(x, tuple) for x in lasts), lasts
        phases = re.findall(r"phase=\"?(\w+)", text(D, mark)); line = f"round {number}: inside {inside}, saves took {[round(x, 2) for x in lengths]}, last phase {phases[-1] if phases else None}, changes {sum(done.values())}:"
        if not inside: print(line, "not counted", flush=True); return False
        for name, red in PROGRAMS.items():
            X = f"{D}-{name}"; shutil.copytree(D, X); at = os.path.getsize(X + "/log"); begun = time.time(); p, w = start(red, X)
            if w:
                took = time.time() - begun; bad = wrong(w, done, lasts); save(); p.kill(); p.wait(); p, w = start(red, X); again = wrong(w, done, lasts) if w else "no start after a save"
                results[name]["good" if not bad and not again else "WRONG"] += 1; line += f" {name} {took:.1f}s" + (f" WRONG {bad[:4]} {again[:4]}" if bad or again else ""); failed |= bool(bad or again)
                if w: p.kill(); p.wait()
            else:
                results[name]["no start"] += 1; failed = True; line += f" {name} NOSTART({p})"; print("  NOSTART", number, name, *[l[:900] for l in text(X, at).splitlines()[-8:]], sep="\n    ", flush=True)
            p = None; shutil.rmtree(X, True)
        print(line, flush=True); return True
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p is not None and not isinstance(p, int): p.kill(); p.wait()
        if failed and len(KEPT) < KEEP: KEPT.append(D)
        else: shutil.rmtree(D, True)
KEPT, RESULTS = [], {name: collections.Counter() for name in PROGRAMS}
number = counted = 0; BEGUN = time.time()
while counted < ROUNDS and number < 4 * ROUNDS and time.time() - BEGUN < 7000:
    number += 1
    try: counted += turn(number, RESULTS)
    except Exception as e: print("ROUNDFAIL", number, repr(e)[:900], flush=True); RESULTS[MAKER]["round failed"] += 1
print("STARTS of files made by", MAKER, "rounds inside a save", counted, "of", number, {k: dict(v) for k, v in RESULTS.items()}, "kept", KEPT, flush=True)
sys.exit(any(set(v) - {"good"} for v in RESULTS.values()))
