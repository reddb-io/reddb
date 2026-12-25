"""slices_stall.py NAME=PROGRAM[,ENV=VALUE...]...   Where writers stand still beside the slices, and what a load of 1 million rows waits for.
Loopback, made-up data. When no UPDATE ends for a quarter of a second, the stacks of the server are printed."""
import collections, json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[1:]]
ROWS, SECONDS, CLIENTS, WIRE, HTTP = 1000000, 40, int(os.environ.get("CLIENTS", "48")), 45798, 45796
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def load(k):
    w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, CLIENTS * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def update(k, end, last, q):
    w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end:
        s = f"UPDATE t SET n = n + 1 WHERE id = {r.randrange(ROWS)}"; t = time.time(); w.query(frame(s)); now = time.time(); last.value = now
        if now - t > .1: out.append((round(t, 3), round(now - t, 3)))
    q.put(out)
def start(red, extra, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info,reddb_server::storage::unified::store::checkpoint_slices=debug,reddb::storage::startup=debug", **extra); log = open(D + "/log", "ab")
    p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    t = time.time()
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w
        except (OSError, EOFError): time.sleep(.1)
    raise RuntimeError("no start")
def stacks(p):
    text = subprocess.run(["sudo", "gdb", "-p", str(p.pid), "-batch", "-nx", "-ex", "set pagination off", "-ex", "thread apply all bt 45"], capture_output=True, text=True, timeout=120).stdout
    found = collections.Counter()
    for part in re.split(r"\nThread \d+ ", text)[1:]:
        names = [re.sub(r"::h[0-9a-f]{16}$|<.*?>", "", m) for m in re.findall(r"^#\d+\s+(?:0x[0-9a-f]+ in )?(.+?) \(", part, re.M)]
        names = [n[-90:] for n in names if "reddb" in n or "parking_lot" in n or "fsync" in n or "fdatasync" in n or "pwrite" in n]
        found[" < ".join(names[:14])] += 1
    return found
def lines(D, mark=0):
    f = open(D + "/log", errors="replace"); f.seek(mark); return [re.sub(r"\x1b\[[0-9;]*m", "", l.rstrip()) for l in f]
def turn(name, red, extra):
    D = tempfile.mkdtemp(prefix="trial-", dir="/tmp"); p = None; many = []
    try:
        p, w = start(red, extra, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        t = time.time(); many = [mp.Process(target=load, args=(k,)) for k in range(CLIENTS)]; [x.start() for x in many]; [x.join() for x in many]; loaded = time.time() - t
        while True:
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        saved = time.time() - t - loaded; text = "\n".join(lines(D))
        cuts = [tuple(map(float, m)) for m in re.findall(r"rows=(\d+) left_out=(\d+) slices=(\d+) held_max_ms=([\d.]+) held_total_ms=(\d+) took_ms=(\d+)", text)]
        held = [tuple(map(int, m)) for m in re.findall(r"checkpoint held writers.*?held_ms=(\d+).*?collections_ms=(\d+).*?publication_ms=(\d+)", text)]
        print("LOAD", json.dumps(dict(program=name, load_s=round(loaded, 1), save_s=round(saved, 1), passes=len(cuts), sliced_rows=sum(c[0] for c in cuts), left_out=sum(c[1] for c in cuts), slices=sum(c[2] for c in cuts), held_ms=sum(c[4] for c in cuts), took_ms=sum(c[5] for c in cuts), long_holds=len(held), long_held_ms=sum(h[0] for h in held), copies=len(re.findall("whole collection", text)), late=re.findall(r"written_ms=(\d+).*?cut_ms=(\d+)", text)[:40])), flush=True)
        print("\n".join("  " + l[11:27] + l[27:][-230:] for l in text.split("\n") if "checkpoint" in l and "TRIAL" not in l)[:6000], flush=True)
        mark = os.path.getsize(D + "/log"); q, last = mp.Queue(), mp.Value("d", time.time(), lock=False); end = time.time() + SECONDS
        many = [mp.Process(target=update, args=(k, end, last, q)) for k in range(CLIENTS)]; [x.start() for x in many]; time.sleep(1); seen, dumps = [], 0
        while time.time() < end:
            stood = time.time() - last.value
            if stood > .25 and dumps < 5:
                began = last.value; got = stacks(p); dumps += 1; seen.append(began); print(f"STALL {name} no UPDATE since {time.strftime('%H:%M:%S', time.gmtime(began))}.{int(began % 1 * 1000):03d}", flush=True)
                for stack, n in got.most_common(14): print(f"   {n:3d} x {stack}", flush=True)
                time.sleep(1.5)
            time.sleep(.01)
        waits = sorted((x for _ in many for x in q.get(timeout=SECONDS + 300)), key=lambda x: -x[1]); [x.join() for x in many]
        print("WAITS", name, len(waits), "over 100 ms, longest:", [(time.strftime("%H:%M:%S", time.gmtime(a)) + f".{int(a % 1 * 1000):03d}", b) for a, b in waits[:12]], flush=True)
        for began in ([waits[0][0]] if waits else []) + seen[:3]:
            print(f"LOG around {time.strftime('%H:%M:%S', time.gmtime(began))}.{int(began % 1 * 1000):03d}", flush=True)
            for l in lines(D, mark):
                m = re.match(r"\d+-\d+-\d+T(\d+):(\d+):([\d.]+)Z", l)
                if m and -1 < (int(m[1]) * 3600 + int(m[2]) * 60 + float(m[3])) - began % 86400 < 3: print("   " + l[11:23] + " " + l[27:330], flush=True)
    except Exception as e: print("STALLFAIL", name, repr(e)[:700], flush=True)
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
for name, (red, *extra) in sides: turn(name, red, dict(x.split("=", 1) for x in extra))
