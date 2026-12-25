"""b1016_load.py NAME=PROGRAM...   One-row UPDATEs of 4 clients in the last fifth of a table of 1 million rows,
alone, beside 1 client and beside 4 clients that change 2,000 rows per statement in the other fifths. Server on 2 CPUs, 2 GiB.
Loopback, made-up data, a fresh server per case. Checks the sum at the end. Lines B1016 of the server's log say where the time goes."""
import collections, datetime, json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [a.split("=", 1) for a in sys.argv[1:]]
ROWS, SECONDS, WIRE, HTTP = 1000000, 60, 45798, 45796
MANY, ONES, PART = int(os.environ.get("STATEMENT_ROWS", "2000")), 4, ROWS // 5
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
SERVER, CLIENT = os.environ.get("SERVER_CPUS", "0,1"), os.environ.get("CLIENT_CPUS", "2,3")
def quiet(): os.sched_setaffinity(0, {int(c) for c in CLIENT.split(",")})
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def load(k):
    quiet(); w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, 8 * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def change(k, rows, end, q):
    quiet(); w = Wire(); w.s.settimeout(300); r = random.Random(k); out = []
    while time.time() < end:
        if rows == 1: s = f"UPDATE t SET n = n + 1 WHERE id = {4 * PART + r.randrange(PART)}"
        else: first = k * PART + r.randrange(PART - rows); s = f"UPDATE t SET n = n + 1 WHERE id >= {first} AND id < {first + rows}"
        t = time.time(); w.query(frame(s)); out.append((t, time.time()))
    q.put((rows, out))
def disk(D):
    # One entry for each start: class of the disk, first write in microseconds, wait of a group of commits.
    text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read())
    return [tuple(m[1].strip('"') if (m := re.search(rf"\b{k}=(\S+)", l)) else None for k in ("storage_tier", "baseline_fsync_us", "group_commit_window_us")) for l in text.splitlines() if "baseline_fsync_us=" in l]
def start(red, D):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info,reddb_server::storage::unified::store::checkpoint_slices=debug,reddb_server::storage::unified::store::impl_pages=debug"); log = open(D + "/log", "ab"); t = time.time()
    p = subprocess.Popen(["taskset", "-c", SERVER, red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while time.time() - t < 300 and p.poll() is None:
        try: w = Wire(); w.s.settimeout(300); return p, w
        except (OSError, EOFError): time.sleep(.1)
    raise RuntimeError("no start: " + open(D + "/log", errors="replace").read()[-600:])
def metrics():
    out = {}
    for l in urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/metrics", timeout=60).read().decode().splitlines():
        if l[:1] != "#" and re.search("wait|pace|stall|headroom|backpressure|checkpoint|governor|whole", l):
            k, _, v = l.rpartition(" ")
            try: out[k] = float(v)
            except ValueError: pass
    return out
def gaps(text, seen, begin):
    # The gate is held from (end - held) to end. Between two of them the table is open.
    held = []
    for at, ms in re.findall(r"(\d{4}-\d\d-\d\dT[\d:.]+Z)[^\n]*B1016 gate waited_ms=\d+ held_ms=(\d+)", text):
        e = datetime.datetime.fromisoformat(at.replace("Z", "+00:00")).timestamp(); held.append((e - int(ms) / 1e3, e))
    held.sort(); ones = sorted(b for r, out in seen if r == 1 for a, b in out); kinds = collections.OrderedDict((k, [0, 0.0, 0]) for k in ("under 2 ms", "2 to 20 ms", "20 to 100 ms", "100 ms and more"))
    longest = []
    for (_, a), (b, _) in zip([(0, begin)] + held, held + [(begin + SECONDS, 0)]):
        ms = max(b - a, 0) * 1e3; k = "under 2 ms" if ms < 2 else "2 to 20 ms" if ms < 20 else "20 to 100 ms" if ms < 100 else "100 ms and more"
        inside = [x for x in ones if a <= x <= b]; kinds[k][0] += 1; kinds[k][1] += ms; kinds[k][2] += len(inside)
        # In a long gap: the longest stretch without any answer to a one-row client.
        if ms >= 100: longest.append((round(ms), len(inside), round(max(y - x for x, y in zip([a] + inside, inside + [b])) * 1e3)))
    print("  GAPS", json.dumps({k: dict(gaps=n, ms=round(t), one_row_answers=c) for k, (n, t, c) in kinds.items()}), "held_ms", round(sum(b - a for a, b in held) * 1e3), flush=True)
    at = lambda l: datetime.datetime.fromisoformat(re.search(r"\d{4}-\d\d-\d\dT[\d:.]+Z", l)[0].replace("Z", "+00:00")).timestamp() - begin
    events = [(a - begin, f"GAP begins, {round((b - a) * 1e3)} ms") for (_, a), (b, _) in zip([(0, begin)] + held, held + [(begin + SECONDS, 0)]) if b - a >= .1]
    for l in text.splitlines():
        if re.search("a pass of slices begins|went into its base in slices|the slices of a delta end|a reader ends the slices|off-lock volume delta checkpoint completed|checkpoint held writers|whole", l) and re.search(r"\d{4}-\d\d-\d\dT", l):
            who = "worker " if "query{" not in l else "STATEMENT "
            fields = " ".join(re.findall(r"\b(?:rows|left_out|slices|held_max_ms|took_ms|passes|last_rows|share|reason|elapsed_ms|held_ms|indexes_ms|trigger_\w+|headroom_wait_ms_max|lock_hold_ms_last)=\S+", l))
            events.append((at(l), who + re.search("a pass of slices begins|went into its base in slices|the slices of a delta end[a-z ]*|a reader ends the slices|off-lock volume delta checkpoint completed|checkpoint held writers|whole", l)[0] + " " + fields))
    print("  TIMES", *[f"{s:7.3f} {what[:420]}" for s, what in sorted(events)][:160], sep=chr(10) + "    ", flush=True)
    plain = re.sub(r"\x1b\[[0-9;]*m", "", text).splitlines()
    ends = [l for l in plain if "the slices of a delta end" in l and " passes=" in l]
    lists = [l for l in plain if "went into its base in slices" in l]
    number = lambda name, l: int(float((re.search(r"\b" + name + r"=([0-9.]+)", l) or [0, "-1"])[1]))
    print("  PASSES per checkpoint", [number("passes", l) for l in ends], "last list", [number("last_rows", l) for l in ends], flush=True)
    print("  LISTS rows/ms", [(number("rows", l), number("took_ms", l)) for l in lists], flush=True)
    print("  CHECKPOINT ms", [number("elapsed_ms", l) for l in plain if "off-lock volume delta checkpoint completed" in l], flush=True)
    for word in ("the log references of changed rows are dropped", "changed rows have no retained WAL record", "the slices of a delta end early"):
        said = [l[-260:] for l in plain if word in l]
        print("  SAID", word, len(said), *said[:4], sep=" | ", flush=True)
    silent = sorted(((y - x, x - begin) for x, y in zip([begin] + ones, ones + [begin + SECONDS])), reverse=True)[:8]
    print("  SILENT one-row clients (ms, at s)", [(round(d * 1e3), round(t, 1)) for d, t in silent], flush=True)
    print("  LONG GAPS (ms, one-row answers inside, longest silence ms)", sorted(longest, reverse=True)[:25], flush=True)
    both = sorted((b, r, b - a) for r, out in seen for a, b in out); slow = [x for x in both if x[2] >= .3]
    print("  SLOW", collections.Counter((r, int(b - begin)) for b, r, _ in slow if r == 1).most_common(20), "large slow", sum(1 for x in slow if x[1] != 1), flush=True)
def few(v):
    v = sorted(v)
    return dict(count=len(v), p50=round(v[len(v) // 2], 1), p99=round(v[len(v) * 99 // 100], 1), most=round(v[-1], 1), total_s=round(sum(v) / 1e3, 1)) if v else dict(count=0)
def case(name, red, large):
    D = tempfile.mkdtemp(prefix="b1016-", dir="/tmp"); p = None; many = []
    try:
        p, w = start(red, D); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        many = [mp.Process(target=load, args=(k,)) for k in range(8)]; [x.start() for x in many]; [x.join() for x in many]; assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while True:
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        before = metrics(); mark = os.path.getsize(D + "/log"); used = cpu(p.pid); q = mp.Queue(); end = time.time() + SECONDS
        many = [mp.Process(target=change, args=(k, MANY, end, q)) for k in range(large)] + [mp.Process(target=change, args=(100 + k, 1, end, q)) for k in range(ONES)]
        [x.start() for x in many]; seen = [q.get(timeout=SECONDS + 300) for _ in many]; [x.join() for x in many]; used = cpu(p.pid) - used
        waits = {rows: [(b - a) * 1e3 for r, out in seen if r == rows for a, b in out] for rows in (1, MANY)}; changed = len(waits[1]) + MANY * len(waits[MANY])
        total = int(re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t")))[1])
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()[mark:])
        after = metrics(); print("  METRICS", json.dumps({k: round(v - before.get(k, 0), 3) for k, v in after.items() if v != before.get(k, 0)}), flush=True)
        if large: gaps(text, seen, end - SECONDS)
        holds = [{k: int(v) for k, v in re.findall(r"\b(held_ms|wal_sync_ms|collections_ms|catalog_ms|indexes_ms|publication_ms|wal_truncation_ms|bases_ms)=(\d+)", l)} for l in text.splitlines() if "checkpoint held writers" in l]
        print("  HOLDS", *[json.dumps(h) for h in holds[:40]], sep=chr(10) + "    ", flush=True)
        print("  LONG LINES", *[l[:420] for l in text.splitlines() if re.search(r"B1016 checkpoint us=[0-9]{6,}|held_ms=[0-9]{4,}|WARN|ERROR|checkpoint held", l)][:60], sep=chr(10) + "    ", flush=True)
        num = lambda pattern: [int(x) for x in re.findall(pattern, text)]
        inside = [tuple(map(int, x)) for x in re.findall(r"B1016 rows=\d+ rows_locked_ms=(\d+) prepared_ms=(\d+) fence_ms=(\d+)", text)]; ended = [tuple(map(int, x)) for x in re.findall(r"B1016 written_ms=(\d+) indexed_ms=(\d+)", text)]
        gate = [(int(a), int(b)) for a, b in re.findall(r"B1016 gate waited_ms=(\d+) held_ms=(\d+)", text)]
        print("CASE", json.dumps(dict(program=name, large_clients=large, disk=disk(D), statement_rows=MANY, right=total == changed, cpu_s=round(used, 1), one_row=few(waits[1]), large=few(waits[MANY]))), flush=True)
        print("  WHERE", json.dumps(dict(one_waited_at_gate=few(num(r"B1016 one waited_ms=(\d+)")), large_waited_at_gate=few([a for a, _ in gate]), gate_held=few([b for _, b in gate]), find=few(num(r"B1016 find ms=(\d+)")),
            rows_locked=few([a for a, _, _ in inside]), prepared=few([b - a for a, b, _ in inside]), fence_waited=few([c - b for _, b, c in inside]), written=few([a - i[2] for (a, _), i in zip(ended, inside)]) if large == 1 else None, indexed=few([b - a for a, b in ended]),
            disk=few([x / 1e3 for x in num(r"B1016 disk us=(\d+)")]), checkpoint=few([x / 1e3 for x in num(r"B1016 checkpoint us=(\d+)")]),
            whole_table_reads=len(re.findall("B1016 reads the whole table", text)), stops=few(num(r"checkpoint held writers.*?held_ms=(\d+)")))), flush=True)
        print("  WAY", collections.Counter(re.findall(r"B1016 way (.*)", text)).most_common(6), collections.Counter(re.sub(r"found=\d+", "found=N", x) for x in re.findall(r"B1016 range gave up: (.*)", text)).most_common(6), flush=True)
        print("  FIRST", *[l[:200] for l in text.splitlines() if "B1016" in l and "one waited" not in l][:14], sep="\n    ", flush=True)
        return total == changed
    except Exception as e:
        print("CASEFAIL", name, large, repr(e)[:700], flush=True); return False
    finally:
        [x.kill() for x in many if x.is_alive()]
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for large in (1, 4):
    for name, red in sides: good &= case(name, red, large)
sys.exit(not good)
