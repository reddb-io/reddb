"""bigrows.py PROGRAM...  Six clients update large rows while one creates and drops small tables. Does every statement get an answer? Linux, needs gdb."""
import base64, os, random, re, shutil, subprocess, sys, threading, time, urllib.request
NAMES = sys.argv[1:]; sys.argv = ["killsupd.py", "0"]
import killsupd as k
SECONDS, ROWS, STUCK = 240, 40_000, 40; text = lambda r: base64.urlsafe_b64encode(r.randbytes(7_200)).decode().replace("-", ".")
def work(name, step, stop, busy, longest, errors):
    w = k.Wire(); w.s.settimeout(600); i = 0
    try:
        while not stop.is_set():
            q = step(i); busy[name] = (time.time(), q[:60]); w.q(q); longest[name + " n"] = i + 1; took = time.time() - busy.pop(name)[0]; longest[name] = max(longest.get(name, 0), took); i += 1
    except Exception as e:
        if not stop.is_set(): errors.append(f"{name}: {e!r}"[:300])
for red in map(os.path.abspath, NAMES):
    shutil.rmtree(k.W, True); os.makedirs(k.W + "/d"); os.environ.pop("MODE", None); p = k.start(red); w = k.Wire(); r = random.Random(1); w.q("CREATE TABLE big (id INT PRIMARY KEY, n INT, body TEXT)")
    for a in range(0, ROWS, 50): w.q("INSERT INTO big (id, n, body) VALUES " + ",".join(f"({i}, 0, '{text(r)}')" for i in range(a, a + 50)))
    k.http("/checkpoint", {}); stop = threading.Event(); busy, longest, errors = {}, {}, []
    def update(c): rnd = random.Random(c); return lambda i: f"UPDATE big SET n = n + 1, body = '{text(rnd)}' WHERE id = {rnd.randrange(ROWS)}"
    jobs = [(f"update{c}", update(c)) for c in range(6)] + [("tables", lambda i: f"CREATE TABLE small{i // 2} (id INT, v TEXT)" if i % 2 == 0 else f"DROP TABLE small{i // 2}")]
    ts = [threading.Thread(target=work, args=(n, s, stop, busy, longest, errors), daemon=True) for n, s in jobs]; [t.start() for t in ts]; end = time.time() + SECONDS; stuck = None
    while time.time() < end and not stuck and p.poll() is None:
        time.sleep(1); old = [(n, round(time.time() - at), q) for n, (at, q) in list(busy.items()) if time.time() - at > STUCK]; stuck = old or None
    name = os.path.basename(red); print(("STUCK" if stuck else "ANSWERED"), name, stuck or "", "longest", {n: round(v, 2) for n, v in sorted(longest.items())}, errors[:3], "exit", p.poll(), flush=True)
    log = re.sub(r"\x1b\[[0-9;]*m", "", open(k.W + "/log", errors="replace").read()); 
    try: m = {} if stuck else {l.split()[0][24:]: l.split()[1] for l in urllib.request.urlopen(f"http://127.0.0.1:{k.P}/metrics", timeout=30).read().decode().splitlines() if l.startswith("reddb_checkpoint_") and ("handoff_enq" in l or "off_lock_prepared" in l)}
    except Exception as e: m = repr(e)
    print("saves", log.count("checkpoint held writers"), m, flush=True)
    if stuck:
        out = subprocess.run(["sudo", "gdb", "-p", str(p.pid), "-batch", "-ex", "thread apply all bt 45"], capture_output=True, text=True).stdout; shown = 0
        for part in out.split("\nThread ")[1:]:
            if re.search(r"prewrite|lock_ownership|flush_paged|persist_checkpoint|prepare_sparse|capture_pages", part) and shown < 6: shown += 1; print("Thread " + "\n".join(l[:170] for l in part.splitlines() if l.startswith("#") or "(" in l)[:5000], "\n---", flush=True)
    stop.set(); p.kill(); p.wait(); time.sleep(1)
