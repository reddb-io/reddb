# vproof.py NEW OLD OUTDIR [ROUNDS]   Is every confirmed vector stored AND found by the search, and nothing else? Loopback only, throwaway data.
# NEW: program without the second log record. OLD: published version. Runs the same steps with both, and folders of one opened by the other.
import http.client, json, os, random, re, shutil, signal, subprocess, sys, tempfile, threading, time
NEW, OLD, OUT = (os.path.abspath(x) for x in sys.argv[1:4]); ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 12
sys.argv = ["vload.py", "0", "0", "0", "x"]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import vload; vload.DIM = 16  # a statement holds at most 8192 words
os.makedirs(OUT, exist_ok=True); BASE = 15900; bad = 0; lock = threading.Lock()
def say(ok, what, more=""):
    global bad
    bad += ok is False; print({True: "ok", False: "NO", None: "--"}[ok], what, more, flush=True)
class Server:
    all = []
    def __init__(self, red, folder, port=BASE, *more, env=None, role="standalone"):
        Server.all.append(self); self.red, self.folder, self.port, self.more, self.env, self.role = red, folder, port, more, env or {}, role; os.makedirs(folder, exist_ok=True); self.start()
    def start(self):
        t = time.time(); log = open(self.folder + ".log", "ab")
        self.p = subprocess.Popen([self.red, "server", "--role", self.role, "--no-auth", "--http", "--grpc", "--path", self.folder + "/a.rdb", "--http-bind", f"127.0.0.1:{self.port}", "--wire-bind", f"127.0.0.1:{self.port + 50}", "--grpc-bind", f"127.0.0.1:{self.port + 25}", *self.more], stdout=log, stderr=log, env={**os.environ, "RED_BACKUP_ON_SHUTDOWN": "0", **self.env})
        while True:
            try: self.http("GET", "/health"); break
            except OSError:
                if self.p.poll() is not None or time.time() - t > 60: raise SystemExit(f"does not start: {self.folder}: " + open(self.folder + ".log", errors="replace").read()[-1500:])
                time.sleep(.01)
        self.ready = time.time() - t; return self
    def http(self, method, path, body=None):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60); c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"}); r = c.getresponse(); return r.status, r.read().decode()
    def wire(self): vload.WIRE = self.port + 50; return vload.Wire()
    def kill(self): self.p.kill(); self.p.wait()
    def stop(self): self.p.terminate(); self.p.wait()
CREATE = f"CREATE VECTOR v DIM {vload.DIM} METRIC cosine"
def insert(ids): return vload.INS + ",".join(vload.row(i) for i in ids)
def names(body): return {int(x) for x in re.findall(rb'\bv_(\d+)\b', body)}
def stored(w): return names(w.ask("SELECT content FROM v"))
def search(w, i, mode="APPROXIMATE", limit=1, old=False): return names(w.ask(f"VECTOR SEARCH v SIMILAR TO {vload.vec(i)} MODE {mode} LIMIT {limit}"))
def found(w, ids, mode="APPROXIMATE"): return {i for i in ids if i in search(w, i, mode)}
def check(w, what, want, never=(), extra_ok=False):
    want, never = set(want), set(never); have = stored(w)
    if extra_ok: have &= want
    say(have == want, f"{what}: stored", f"{len(have)} of {len(want)}, missing {sorted(want - have)[:5]}, extra {sorted(have - want)[:5]}")
    for mode in ("APPROXIMATE", "EXACT"):
        f = found(w, want, mode); say(f == want, f"{what}: found, {mode}", f"{len(f)} of {len(want)}, missing {sorted(want - f)[:5]}")
        g = found(w, never, mode); say(not g, f"{what}: not found, {mode}", f"{len(g)} of {len(never)} hidden ones shown {sorted(g)[:5]}")
def kills(name, red, folder):
    """Clients write in transactions and alone; the server is killed at a random moment."""
    s = Server(red, folder); w = s.wire(); w.ask(CREATE); w.ask("SET CONFIG runtime.result_cache.enabled = false"); good, nxt, r = set(), [0], random.Random(7); lost = extra = split = approx = shown = 0
    for n in range(ROUNDS):
        sure, open_, maybe, stop = set(), [], [], threading.Event(); w = s.wire(); w.ask("BEGIN"); left = list(range(900000 + n * 10, 900010 + n * 10)); w.ask(insert(left))
        def client(k, c):
            while not stop.is_set():
                with lock: a = nxt[0]; nxt[0] += 20
                ids = list(range(a, a + 20)); state = "open"
                try:
                    if k % 2:
                        for sql in ["BEGIN", insert(ids[:7]), insert(ids[7:8]), insert(ids[8:])]: c.ask(sql)
                        state = "maybe"; c.ask("COMMIT"); sure.update(ids)
                    else:
                        state = "one"
                        for i in ids: c.ask(insert([i])); sure.add(i)
                except (OSError, EOFError):
                    (maybe if state == "maybe" else open_ if state == "open" else maybe).append(ids if state != "one" else [i]); return
        ts = [threading.Thread(target=client, args=(k, s.wire())) for k in range(4)]; [t.start() for t in ts]; time.sleep(r.uniform(.05, .8)); s.kill(); stop.set(); [t.join() for t in ts]
        s.start(); w = s.wire(); have = stored(w); good |= sure
        for ids in maybe:
            part = have & set(ids); split += len(part) not in (0, len(ids)); good |= part
        never = left + [i for ids in open_ for i in ids]; lost += len(good - have); extra += len(have - good)
        look = sorted(sure | {i for ids in maybe for i in ids if i in good}) + r.sample(sorted(good), min(50, len(good)))
        f = found(w, look); approx += len(set(look) - f); shown += len(found(w, never))
        w.ask("BEGIN"); w.ask(insert(range(800000 + n * 10, 800010 + n * 10))); w.ask("ROLLBACK")
    say(not (lost or extra or split or approx or shown), f"{name}: {ROUNDS} kills, {len(good)} vectors", f"lost {lost}, extra {extra}, half transactions {split}, stored but not found {approx}, unconfirmed found {shown}")
    s.kill(); return good, list(range(800000, 800000 + ROUNDS * 10))
def rollback(name, red, folder):
    s = Server(red, folder); w = s.wire(); w.ask(CREATE); w.ask(insert(range(30))); search(w, 1)
    w.ask("BEGIN"); w.ask(insert(range(100, 110))); w.ask(insert([110])); own = found(w, range(100, 111)); say(len(own) == 11, f"{name}: own open vectors found inside the transaction", f"{len(own)} of 11"); w.ask("ROLLBACK")
    check(w, f"{name}: after ROLLBACK", range(30), range(100, 111)); s.kill(); s.start(); check(s.wire(), f"{name}: ROLLBACK, kill", range(30), range(100, 111)); s.stop(); s.start(); check(s.wire(), f"{name}: ROLLBACK, stop", range(30), range(100, 111)); s.kill()
def change(name, red, folder):
    s = Server(red, folder); w = s.wire(); w.ask(CREATE); w.ask(insert(range(100))); w.ask(insert(range(100, 200))); search(w, 1)
    w.ask("DELETE FROM v WHERE content = 'v_3'"); w.ask("DELETE FROM v WHERE content = 'v_4'")
    body = w.ask("SELECT rid, content FROM v WHERE content = 'v_5'"); rid = re.search(rb'\brid\W+(\d+)', body); status = "no rid: " + body[:200].decode(errors="replace")
    if rid:
        far = json.loads(vload.vec(5000)); status = s.http("PATCH", f"/collections/v/vectors/{int(rid[1])}", {"dense": far})
        if status[0] != 200: status = s.http("PATCH", f"/collections/v/entities/{int(rid[1])}", {"fields": {"dense": far}})
    say(None, f"{name}: change of a vector over HTTP", str(status)[:200]); changed = isinstance(status, tuple) and status[0] == 200
    try: w.ask(f"UPDATE v SET embedding = {vload.vec(6000)} WHERE content = 'v_6'"); say(None, f"{name}: UPDATE v SET embedding", "accepted"); sql = True
    except RuntimeError as e: say(None, f"{name}: UPDATE v SET embedding", str(e)[:160]); sql = False
    for step in ("live", "kill", "stop"):
        if step != "live": getattr(s, step)(); s.start(); w = s.wire()
        want = set(range(200)) - {3, 4, 5, 6}; check(w, f"{name}: DELETE, {step}", want | {5, 6}, [3, 4]) if not (changed or sql) else check_changed(w, name, step, want, changed, sql)
    s.kill()
def check_changed(w, name, step, want, changed, sql):
    f = found(w, want); say(f == want, f"{name}: changes, {step}: the others found", f"{len(f)} of {len(want)}"); say(not found(w, [3, 4]), f"{name}: changes, {step}: deleted ones not found")
    for on, at, i in ((changed, 5000, 5), (sql, 6000, 6)):
        if on:
            for mode in ("EXACT", "APPROXIMATE"): got = search(w, at, mode); say(None if got == {i} else False, f"{name}: changes, {step}: v_{i} found at its new place, {mode}", str(got))
def replica(name, red, folder):
    os.makedirs(folder + "-lease", exist_ok=True); p = Server(red, folder + "-p", BASE, role="primary"); w = p.wire(); w.ask(CREATE); w.ask(insert(range(20)))
    r = Server(red, folder + "-r", BASE + 100, "--primary-addr", f"http://127.0.0.1:{BASE + 25}", role="replica", env={"RED_BACKEND": "fs", "RED_FS_PATH": folder + "-lease"})
    def arrive(want):
        end = time.time() + 30
        while time.time() < end:
            try:
                if stored(r.wire()) == set(want): return
            except RuntimeError: pass
            time.sleep(.2)
    arrive(range(20)); check(r.wire(), f"{name}: replica, first rows", range(20))
    w.ask("BEGIN"); w.ask(insert(range(20, 60))); w.ask(insert([60])); w.ask("COMMIT"); w.ask(insert([61])); w.ask("DELETE FROM v WHERE content = 'v_7'"); want = set(range(62)) - {7}
    arrive(want); check(r.wire(), f"{name}: replica, rows after its first search", want, [7]); r.kill(); r.start(); arrive(want); check(r.wire(), f"{name}: replica killed and started", want, [7])
    w.ask(insert(range(62, 80))); want |= set(range(62, 80)); arrive(want); p.kill(); end = time.time() + 40
    while True:
        status = r.http("POST", "/admin/failover/promote", {"holder_id": "v", "ttl_ms": 60000})
        if status[0] == 200 or time.time() > end: break
        time.sleep(1)
    say(status[0] == 200, f"{name}: takeover", str(status)[:160]); w = r.wire(); check(w, f"{name}: after the takeover", want, [7])
    w.ask(insert(range(80, 90))); want |= set(range(80, 90)); check(w, f"{name}: writes after the takeover", want, [7]); r.kill()
def step(f, *a):
    try: return f(*a)
    except Exception as e: say(False, f"{a[0]}: {f.__name__} stopped", repr(e)[:300])
    finally: [s.kill() for s in Server.all]; Server.all.clear()
print(subprocess.run([NEW, "version"], capture_output=True, text=True).stdout, subprocess.run([OLD, "version"], capture_output=True, text=True).stdout)
root = tempfile.mkdtemp(prefix="vproof.", dir="/var/tmp" if os.name == "posix" else None)
for name, red, other in (("new", NEW, OLD), ("old", OLD, NEW)):
    step(rollback, name, red, f"{root}/{name}-rollback"); step(change, name, red, f"{root}/{name}-change"); step(replica, name, red, f"{root}/{name}-replica"); got = step(kills, name, red, f"{root}/{name}-kills")
    if got:
        good, never = got
        for how in ("killed", "stopped"):
            f = f"{root}/{name}-to-{how}"; shutil.copytree(f"{root}/{name}-kills", f)
            if how == "stopped": Server(red, f).stop()
            def across(label): s = Server(other, f); w = s.wire(); check(w, label, good, never); w.ask("BEGIN"); w.ask(insert(range(700000, 700020))); w.ask("COMMIT"); s.kill(); s = Server(red, f); check(s.wire(), label + ", and back", good | set(range(700000, 700020)), never); s.kill()
            step(across, f"folder of {name}, {how}, opened by the other version")
            # An update: the new version writes into this folder, is killed, and starts again.
            f = f"{root}/{name}-kept-{how}"; shutil.copytree(f"{root}/{name}-kills", f)
            if how == "stopped": Server(red, f).stop()
            def update(label): s = Server(other, f); w = s.wire(); w.ask("BEGIN"); w.ask(insert(range(700000, 700100))); w.ask(insert(range(700100, 700200))); w.ask("COMMIT"); s.kill(); s = Server(other, f); check(s.wire(), label, set(range(700000, 700200)), extra_ok=True); s.kill()
            step(update, f"folder of {name}, {how}, the other version writes 200, killed, starts again")
for f in os.listdir(root):
    if f.endswith(".log"): shutil.copy(f"{root}/{f}", OUT)
print("PROBLEMS", bad)
