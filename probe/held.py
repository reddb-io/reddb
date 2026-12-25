"""held.py CLIENT name=program ...     B-1044: saves of a table that many clients read without a pause.  Linux; loopback, made-up data.
A save after 30,000 changed rows (more than a delta takes), beside 48 readers and two writers. Same time without a save next to it.
Then 1 GiB with rows of 1 KB, then kills during a save beside the readers."""
import array, json, os, re, subprocess, sys, threading, time, urllib.error, urllib.request
CLIENT, PROGRAMS = os.path.abspath(sys.argv[1]), dict(x.split("=") for x in sys.argv[2:])
W, P, FIRST = os.path.abspath("wheld"), 17300, 100_000
ENV = {k: os.environ[k] for k in ("PATH", "HOME")} | {"RUST_LOG": "info,reddb_server::storage=debug", "NO_COLOR": "1"}
def http_(path, body, limit=600):
    try: r = urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}{path}", data=None if body is None else json.dumps(body).encode(), headers={"content-type": "application/json"}), timeout=limit); return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
def start(red, memory):
    t = time.time(); log = open(W + "/log", "ab")
    p = subprocess.Popen(["sudo", "systemd-run", "--quiet", "--scope", "-p", f"MemoryMax={memory}", "-p", "MemorySwapMax=0", "--uid", str(os.getuid()), "env", *[f"{k}={v}" for k, v in ENV.items()],
        red, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while True:
        if p.poll() is not None: raise SystemExit("ended: " + open(W + "/log", errors="replace").read()[-1500:])
        try: s = http_("/health", None, 5)[0]
        except OSError: s = 0
        if s == 200 or s == 503 and time.time() - t > 20: break  # 503 until the next save: B-1056
        if time.time() - t > 240: raise SystemExit("no start: " + open(W + "/log", errors="replace").read()[-3000:])
        time.sleep(.05)
    return p, int(subprocess.run(["pgrep", "-f", f"^{re.escape(red)} server"], capture_output=True, text=True).stdout.split()[0])
def kill(p, pid): subprocess.run(["kill", "-9", str(pid)]); p.wait()
def rss(pid, key): return next(int(l.split()[1]) for l in open(f"/proc/{pid}/status") if l.startswith(key)) // 1024
def said(): return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(W + "/log", errors="replace").read().splitlines()]
def query(sql):
    s, b = http_("/query", {"query": sql}); assert s == 200, (s, b[:400]); return b
def sums(table):
    found = {}
    def look(x):
        for k, v in x.items() if isinstance(x, dict) else enumerate(x):
            if isinstance(v, (dict, list)): look(v)
            elif k in ("c", "n"): found.setdefault(k, v)
    look(json.loads(query(f"SELECT COUNT(*) AS c, SUM(n) AS n FROM {table}"))); return int(found["c"]), int(float(found.get("n") or 0))
class Load:
    def __init__(self, rows, readers):
        self.c = subprocess.Popen([CLIENT, f"127.0.0.1:{P+2}", "run", str(rows), str(readers), str(FIRST), W + "/samples"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True); assert self.c.stdout.readline() == "ON\n"
    def end(self):
        try: self.c.stdin.close()
        except BrokenPipeError: pass
        r = json.loads(self.c.stdout.read()); self.c.wait(); return r
    def longest(self, kind, a, b):
        x = array.array("Q"); x.frombytes(open(W + "/samples." + kind, "rb").read()); v = sorted(x[i + 1] / 1e6 for i in range(0, len(x), 2) if a < x[i] + x[i + 1] and x[i] < b)
        return (round(v[-1]), round(v[int(len(v) * .99)], 1), len(v)) if v else (0, 0, 0)
CHANGED = []  # over RedWire: an HTTP request ends after 30 s
def change(k):
    open(W + "/change.sql", "w").write(f"UPDATE t SET n = n + 1 WHERE id >= {k % 3 * 30000} AND id < {k % 3 * 30000 + 30000}"); mark = len(said()); t = time.time()
    subprocess.run([CLIENT, f"127.0.0.1:{P+2}", "ask", W + "/change.sql"], check=True); CHANGED.append(round(time.time() - t, 1))
    if CHANGED[-1] > 10: print("SLOW CHANGE", CHANGED[-1], "s", *[l[:300] for l in said()[mark:] if "checkpoint" in l][:40], sep=" | ", flush=True)
    return 30000
def save(deferring):
    while True:
        try: s, b = http_("/checkpoint", {"defer_read_collections": True} if deferring else {})
        except Exception as e: return type(e).__name__
        if s == 200: return b[:200]
        time.sleep(.2)
def load(name, memory, rows, pad):
    red = os.path.abspath(PROGRAMS[name]); subprocess.run(["sudo", "rm", "-rf", W]); os.makedirs(W); p, pid = start(red, memory)
    subprocess.run([CLIENT, f"127.0.0.1:{P+2}", "fill", str(rows), "4", str(pad)], check=True); save(False); return red, p, pid
def mid(v): return sorted(v)[len(v) // 2] if v else None
KINDS = {"whole": "republishes a whole collection", "ahead": "copied ahead of its checkpoint", "left": "a reader holds it", "gave up": "gave up a copy", "no memory": "not enough free memory", "waited": "checkpoint waited for scans", "scan": "while a scan still holds"}
def seen(lines): return {k: n for k, v in KINDS.items() if (n := sum(v in l and ("collection=" not in l or re.search(r"collection=\"?t\b", l) is not None) for l in lines))}
def measure(name, memory, rows, pad, saves, readers=48):
    red, p, pid = load(name, memory, rows, pad); base = {x: sums(x)[1] for x in "ts"}; mark0 = len(said()); open(f"/proc/{pid}/clear_refs", "w").write("5"); before = rss(pid, "VmRSS")
    c = Load(rows, readers); time.sleep(3); found, bulk = [], 0
    for k in range(saves):
        bulk += change(k); mark = len(said()); a = time.monotonic_ns(); answer = save(k % 3 == 2); b = time.monotonic_ns(); lines = said()[mark:]
        time.sleep(max(3, (b - a) / 1e9)); found.append({"deferring": k % 3 == 2, "a": a, "b": b, "s": round((b - a) / 1e9, 1), "log": seen(lines), "reasons": [l[-230:] for l in lines if any(v in l for k_, v in KINDS.items() if k_ in ("whole", "gave up")) and "collection=t" in l], "answer": answer[:120], "bulk_s": CHANGED[-1]})
    peak = rss(pid, "VmHWM"); done = c.end(); size = os.path.getsize(W + "/a.rdb") // 1000000; got = {x: sums(x) for x in "ts"}
    assert got["t"] == (rows, base["t"] + done["t"] + bulk) and got["s"] == (1000, base["s"] + done["s"]), ("WRONG DATA", got, base, done, bulk)
    for f in found:
        a, b = f.pop("a"), f.pop("b"); f["update in a save"] = c.longest("t", a, b); f["other table"] = c.longest("s", a, b); f["update without"] = c.longest("t", b + 10**8, b + 10**8 + max(3 * 10**9, b - a) - 2 * 10**8); f["read in a save"] = c.longest("r", a, b)[0]
        print(json.dumps({"program": name, "memory": memory} | f), flush=True)
    print(json.dumps({"program": name, "memory": memory, "rss_mb": before, "peak_mb": peak, "file_mb": size, "reads": done["r"], "changes": done["t"], "whole log": seen(said()[mark0:])}), flush=True)
    kill(p, pid); t = time.time(); p, pid = start(red, memory); again = {x: sums(x) for x in "ts"}; assert again == got, ("WRONG AFTER A KILL", again, got); kill(p, pid); return found, before, peak, size
def table(what, results):
    print(f"\n{what}\n| program | saves | whole table written with the writers waiting | copied beside them | save, s | longest UPDATE in a save, ms (each) | median | p99 | longest without a save, median | memory before / peak, MB | file, MB |\n|" + "---|" * 11)
    for name, runs in results.items():
        f = [x for r in runs for x in r[0]]
        print("| " + " | ".join(str(x) for x in (name, len(f), sum(x["log"].get("whole", 0) for x in f), sum(x["log"].get("ahead", 0) for x in f), mid([x["s"] for x in f]), sorted(x["update in a save"][0] for x in f), mid([x["update in a save"][0] for x in f]), mid([x["update in a save"][1] for x in f]), mid([x["update without"][0] for x in f]), f"{mid([r[1] for r in runs])} / {mid([r[2] for r in runs])}", mid([r[3] for r in runs]))) + " |", flush=True)
def rounds(what, times, *args):
    r = {}
    for turn in range(times):
        for name in list(PROGRAMS)[::1 if turn % 2 == 0 else -1]: r.setdefault(name, []).append(measure(name, *args))
    table(what, r)
rounds("4 GiB, 1,000,000 rows, 48 readers", 3, "4G", 1_000_000, 80, 7)
rounds("1 GiB, 300,000 rows of 1 KB, 48 readers", 2, "1G", 300_000, 1000, 4)
def scan(terms):  # over RedWire: an HTTP request ends after 30 s
    open(W + "/scan.sql", "w").write("SELECT COUNT(*) AS c FROM t WHERE " + " OR ".join(f"pad LIKE '%a{i}%b%z{i}%'" for i in range(terms))); subprocess.run([CLIENT, f"127.0.0.1:{P+2}", "ask", W + "/scan.sql"], check=True)
def scans(name):
    red, p, pid = load(name, "4G", 1_000_000, 80); base = sums("t")[1]; c = Load(1_000_000, 4); time.sleep(1); t = time.time(); scan(20); one = time.time() - t; terms = max(20, min(600, int(20 * 20 / one))); bulk = 0; out = []
    print("SCAN", name, "20 terms", round(one, 1), "s, terms for 20 s:", terms, flush=True)
    for k in range(4):
        bulk += change(k); took = []; mark = len(said())
        def run(): t = time.time(); scan(terms); took.append(round(time.time() - t, 1))
        h = threading.Thread(target=run); h.start(); time.sleep(4); a = time.monotonic_ns(); save(False); b = time.monotonic_ns(); h.join(); time.sleep(2); out.append((a, b, took[0], seen(said()[mark:]) | {"lines": [l[-260:] for l in said()[mark:] if ("held writers" in l or "waited for scans" in l or "collection=t" in l) and "DEBUG" not in l][:12]}))
    done = c.end(); got = sums("t"); assert got == (1_000_000, base + done["t"] + bulk), ("WRONG DATA", got, base, done, bulk); kill(p, pid)
    for a, b, took, log in out: print("SCAN", json.dumps({"program": name, "scan_s": took, "save_s": round((b - a) / 1e9, 1), "longest update in the save": c.longest("t", a, b), "other table": c.longest("s", a, b), "log": log}), flush=True)
for name in PROGRAMS: scans(name)
name = list(PROGRAMS)[-1]; red, p, pid = load(name, "4G", 1_000_000, 80); usual = []; hits = {}
for k in range(12):
    base = {x: sums(x)[1] for x in "ts"}; c = Load(1_000_000, 48); time.sleep(1); bulk = change(k); mark = len(said()); t = time.time(); h = threading.Thread(target=save, args=(False,)); h.start()
    if k < 2: h.join(); usual.append(time.time() - t)
    else: h.join(mid(usual) * (.1 + .09 * (k - 2)))
    over = not h.is_alive(); kill(p, pid); h.join(); done = c.end(); lines = seen(said()[mark:]); hit = "after the save" if over else "in the copy" if lines.get("ahead") else "without a copy"; hits[hit] = hits.get(hit, 0) + 1
    p, pid = start(red, "4G"); got = {x: sums(x) for x in "ts"}
    for x, rows, extra in (("t", 1_000_000, bulk), ("s", 1000, 0)):
        more = got[x][1] - base[x] - done[x] - extra
        if got[x][0] != rows or more not in (0, 1): raise SystemExit(f"WRONG DATA {x}: {got} {base} {done} {bulk} {hit}")  # one change may have been on its way
    print("KILL", k, hit, lines, got, flush=True)
kill(p, pid); print("KILLS", hits); print("END")
