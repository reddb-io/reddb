"""proof.py single ROUNDS PROGRAM...   | replica ROUNDS PRIMARY REPLICA       Page-by-page index removals with real programs. Loopback, made-up data.
single: one folder, the programs in turn: load with 4 clients while checkpoints run, kill at a random moment, start again, compare every row and the index answers with what was confirmed, POST /checkpoint, clean stop, copy the folder for VERIFY.
VERIFY=<program> (optional): compares every index entry with the table in a closed copy of the folder."""
import json, os, random, shutil, signal, subprocess, sys, threading, time, urllib.error, urllib.request
MODE, ROUNDS, PROGRAMS = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
P = 16200; W = os.path.abspath("wpages"); ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; bad = 0
def check(what, good, more=""):
    global bad; bad += not good; print("PASS" if good else "FAIL", what, more if not good else "", flush=True)
def http(port, path, body=None, timeout=300):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except (OSError, EOFError) as e: return 0, repr(e)
    except Exception as e: return 0, repr(e)
def must(port, q):
    s, t = http(port, "/query", {"query": q})
    if s != 200: raise SystemExit(f"{q[:120]}: {s} {t[:300]}")
    return [r["values"] for r in json.loads(t)["result"].get("records", [])]
def start(red, name, port, *extra):
    d = f"{W}/{name}"; os.makedirs(d, exist_ok=True); log = open(f"{W}/{name}.log", "ab")
    p = subprocess.Popen([red, "server", "--no-auth", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env=ENV, stdout=log, stderr=log)
    for _ in range(1200):
        if p.poll() is not None: break
        if http(port, "/query", {"query": "SELECT 1 AS x"}, 5)[0] == 200: return p
        time.sleep(.1)
    raise SystemExit("does not start " + open(log.name, errors="replace").read()[-1500:])
def txt(v): return "NULL" if v is None else f"'{v}'" if isinstance(v, str) else str(v)
class Client:
    """Owns the ids k, k+4, k+8 ...; knows every confirmed row, and the one change that was on its way at a kill."""
    def __init__(self, k): self.k, self.rows, self.next, self.r, self.maybe, self.errors = k, {}, 0, random.Random(k), None, []
    def change(self):
        r = self.r; new = {}
        if len(self.rows) < 400 or r.random() < .3:
            for _ in range(r.choice((1, 1, 20, 100))):
                i = self.next * 4 + self.k; self.next += 1
                new[i] = [None if r.random() < .12 else r.randrange(40), None if r.random() < .12 else r.randrange(5000), None if r.random() < .12 else f"u{i}", 0]
            return "INSERT INTO t (id, same, ordered, single, n) VALUES " + ",".join("(" + ",".join(map(txt, [i, *v])) + ")" for i, v in new.items()), new
        ids = sorted(self.rows); a = r.randrange(len(ids)); ids = ids[a:a + r.choice((1, 1, 1, 30, 200))]; c = r.randrange(6); v = r.randrange(40)
        what = {0: f"SET same = {v}", 1: "SET same = NULL", 2: "SET ordered = ordered + 1", 3: "SET n = n + 1", 4: "SET single = NULL"}.get(c)
        for i in ids:
            x = list(self.rows[i])
            if c == 0: x[0] = v
            if c == 1: x[0] = None
            if c == 2 and x[1] is not None: x[1] += 1
            if c == 3: x[3] += 1
            if c == 4: x[2] = None
            new[i] = None if c == 5 else x
        where = f"WHERE id IN ({','.join(map(str, ids))})"
        return (f"UPDATE t {what} {where}" if what else f"DELETE FROM t {where}"), new
    @staticmethod
    def put(rows, new):
        for i, x in new.items():
            if x is None: rows.pop(i, None)
            else: rows[i] = x
    def run(self, port, stop):
        while not stop.is_set():
            q, new = self.change(); s, t = http(port, "/query", {"query": q})
            if s == 200: self.put(self.rows, new)
            else:
                self.maybe = new
                if s: self.errors.append(f"{s} {t[:200]}")
                return
    def settle(self, stored):
        """The confirmed rows, or those with the change that was on its way; nothing else."""
        mine = {i: x for i, x in stored.items() if i % 4 == self.k}; ok = mine == self.rows
        if not ok and self.maybe is not None: other = dict(self.rows); self.put(other, self.maybe); ok = mine == other
        lost = [i for i in self.rows if i not in mine][:5]; self.maybe = None; self.rows = mine if ok else self.rows; return ok, f"client {self.k}: {len(mine)} stored, {len(self.rows)} confirmed, lost {lost}, errors {self.errors[:2]}"
def table(port): 
    rows = must(port, "SELECT id, same, ordered, single, n FROM t"); d = {r["id"]: [r.get("same"), r.get("ordered"), r.get("single"), r["n"]] for r in rows}
    return d, len(rows) == len(d)
def index_answers(port, d):
    wrong = []
    for v in range(0, 40, 3):
        got = sorted(r["id"] for r in must(port, f"SELECT id FROM t WHERE same = {v}")); want = sorted(i for i, x in d.items() if x[0] == v)
        if got != want: wrong.append(f"same={v}: {len(got)} for {len(want)}")
    for a in range(0, 5000, 500):
        got = sorted(r["id"] for r in must(port, f"SELECT id FROM t WHERE ordered >= {a} AND ordered < {a+100}")); want = sorted(i for i, x in d.items() if x[1] is not None and a <= x[1] < a + 100)
        if got != want: wrong.append(f"ordered {a}: {len(got)} for {len(want)}")
    some = [x[2] for x in d.values() if x[2]]
    for u in random.sample(some, min(30, len(some))):
        got = len(must(port, f"SELECT id FROM t WHERE single = '{u}'"))
        if got != 1: wrong.append(f"single={u}: {got}")
    if some:
        s, t = http(port, "/query", {"query": f"INSERT INTO t (id, single, n) VALUES (-1, '{some[0]}', 0)"})
        if s == 200: wrong.append("a second row with the same UNIQUE value was accepted")
    return wrong
def verify(name, what):
    v = os.environ.get("VERIFY")
    if not v: return
    c = f"{W}/copy"; shutil.rmtree(c, True); shutil.copytree(f"{W}/{name}", c)
    r = subprocess.run([v, "--exact", "verify_folder", "--nocapture"], env={**ENV, "REDDB_VERIFY_FOLDER": c + "/a.rdb"}, capture_output=True, text=True)
    check(f"{what}: every index entry against the table", r.returncode == 0 and "INDEXES RIGHT" in r.stdout, (r.stdout + r.stderr)[-600:]); shutil.rmtree(c, True)
def stop_clean(p):
    p.send_signal(signal.SIGTERM) if os.name != "nt" else p.kill()
    try: p.wait(180)
    except subprocess.TimeoutExpired: check("clean stop", False); p.kill(); p.wait()
SETUP = ["CREATE TABLE t (id INT, same INT, ordered INT, single TEXT, n INT)", "CREATE INDEX t_id ON t (id) USING HASH", "CREATE INDEX by_same ON t (same) USING HASH", "CREATE INDEX by_ordered ON t (ordered) USING BTREE", "CREATE UNIQUE INDEX by_single ON t (single)"]
def load_until(port, clients, seconds, act):
    stop = threading.Event(); n = [0]
    def checkpoints():
        while not stop.is_set(): n[0] += http(port, "/checkpoint", {})[0] == 200; time.sleep(random.random() * .3)
    ts = [threading.Thread(target=c.run, args=(port, stop)) for c in clients] + [threading.Thread(target=checkpoints)]; [t.start() for t in ts]; time.sleep(seconds); act(); stop.set(); [t.join() for t in ts]; return n[0]
if __name__ == "__main__":
    shutil.rmtree(W, True); os.makedirs(W); clients = [Client(k) for k in range(4)]; random.seed(7)
    if MODE == "single":
        for turn in range(ROUNDS):
            red = PROGRAMS[turn % len(PROGRAMS)]; what = f"round {turn} {os.path.basename(red)}"; p = start(red, "a", P)
            if turn == 0: [must(P, q) for q in SETUP]
            n = load_until(P, clients, 3 + random.random() * 4, lambda: (p.kill(), p.wait())); p = start(red, "a", P); d, once = table(P)
            r = [c.settle(d) for c in clients]; check(f"{what}: {len(d)} rows, {n} checkpoints before the kill, every confirmed change is there", once and all(x[0] for x in r), str(r))
            w = index_answers(P, d); check(f"{what}: answers through the indexes", not w, str(w[:5])); s, t = http(P, "/checkpoint", {}); check(f"{what}: checkpoint", s == 200, t[:300]); stop_clean(p); verify("a", what)
    else:
        a, b = PROGRAMS; names = f"primary {os.path.basename(a)}, replica {os.path.basename(b)}"; pa = lambda: start(a, "a", P, "--role", "primary"); pb = lambda: start(b, "b", P + 10, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
        x = pa(); [must(P, q) for q in SETUP]; y = pb()
        for turn in range(ROUNDS):
            box = [y]
            def act():
                box[0].kill(); box[0].wait(); box[0] = pb(); time.sleep(3); x.kill(); x.wait()
            load_until(P, clients, 4, act); y = box[0]; x = pa(); d, once = table(P); r = [c.settle(d) for c in clients]; what = f"{names}, round {turn}"
            check(f"{what}: {len(d)} rows, every confirmed change is on the primary", once and all(v[0] for v in r), str(r)); w = index_answers(P, d); check(f"{what}: answers through the indexes of the primary", not w, str(w[:5]))
            t = time.time(); e = None
            while time.time() - t < 240:
                s, text = http(P + 10, "/query", {"query": "SELECT COUNT(*) AS c FROM t"})
                if s == 200 and json.loads(text)["result"]["records"][0]["values"]["c"] == len(d): e, _ = table(P + 10)
                if e == d: break
                time.sleep(1)
            check(f"{what}: the replica has the same rows", e == d, f"{len(e or {})} for {len(d)}"); w = index_answers(P + 10, d); check(f"{what}: answers through the indexes of the replica", not w, str(w[:5]))
        for q in (P, P + 10): s, t = http(q, "/checkpoint", {}); print("checkpoint", q, s, t[:120])
        stop_clean(y); stop_clean(x); verify("a", names + ": primary"); verify("b", names + ": replica")
    print("FAILURES", bad); sys.exit(bad > 0)
