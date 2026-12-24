"""kills.py ROUNDS PROGRAM…   B-730: 6 clients write keys, documents and rows with a UNIQUE index in batches of 100, in transactions (some rolled back, some left open), while checkpoints by volume run. Kill, start, compare with what was confirmed. The programs take turns on one folder."""
import json, os, random, shutil, signal, socket, subprocess, sys, threading, time, urllib.request
from struct import pack, unpack
ROUNDS, PROGRAMS = int(sys.argv[1]), [os.path.abspath(p) for p in sys.argv[2:]]; W = os.path.abspath("wkills"); P = 16300; bad = 0
def check(what, good, more=""):
    global bad; bad += not good; print("PASS" if good else "FAIL", what, "" if good else str(more)[:700], flush=True)
class Wire:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", P + 2), 60); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.n = 0; self.s.sendall(bytes([0xFE, 1]))
        assert self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "kills"}).encode())[0] == 0x11; assert self.send(0x13, b"{}")[0] == 0x14
    def exact(self, k):
        b = b""
        while len(b) < k:
            x = self.s.recv(k - len(b))
            if not x: raise EOFError
            b += x
        return b
    def send(self, k, body):
        self.n += 1; self.s.sendall(pack("<IBBHQ", 16 + len(body), k, 0, 0, self.n) + body); size, kind, _, _, _ = unpack("<IBBHQ", self.exact(16)); return kind, self.exact(size - 16)
    def q(self, sql):
        b = sql.encode(); k, r = self.send(0x28, pack("<I", len(b)) + b + pack("<I", 0))
        if k != 2 or b'"error"' in r[:200]: raise RuntimeError(f"{sql[:80]}: {r[:300]}")
        return r
def http(path, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{P}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    with urllib.request.urlopen(r, timeout=300) as x: return json.loads(x.read())
def rows(sql): return [r["values"] for r in http("/query", {"query": sql})["result"]["records"]]
def start(red):
    log = open(W + "/log", "ab"); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--no-auth", "--path", W + "/d/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env=env, stdout=log, stderr=log)
    for _ in range(1200):
        if p.poll() is not None: break
        try: http("/query", {"query": "SELECT 1 AS x"}); return p
        except Exception: time.sleep(.1)
    raise SystemExit("does not start: " + open(W + "/log", errors="replace").read()[-1500:])
KINDS = ("keys", "documents", "rows"); there, unsure, never = {k: set() for k in KINDS}, {k: [] for k in KINDS}, {k: set() for k in KINDS}; lock = threading.Lock()
def sql(kind, ids):
    pad = "x" * 200
    if kind == "keys": return "INSERT INTO pairs KV (key, value) VALUES " + ",".join(f"('k{i}','{pad}{i}')" for i in ids)
    if kind == "documents": return "INSERT INTO d DOCUMENT VALUES " + ",".join('({"n":%d,"pad":"%s"})' % (i, pad) for i in ids)
    return "INSERT INTO t (n, u, pad) VALUES " + ",".join(f"({i},'u{i}','{pad}')" for i in ids)
def client(k, first, stop):
    r = random.Random(first * 10 + k); kind = KINDS[k % 3]; w = Wire(); other = Wire(); i = first * 10_000_000 + k * 1_000_000; held = 0
    while not stop.is_set():
        ids = list(range(i, i + 100)); i += 100; c = r.random(); done = False
        try:
            if c < .45: w.q(sql(kind, ids))
            elif c < .9: w.q("BEGIN"); w.q(sql(kind, ids)); w.q("COMMIT")
            elif c < .97 or held: w.q("BEGIN"); w.q(sql(kind, ids)); w.q("ROLLBACK"); never[kind].update(ids); continue
            else: other.q("BEGIN"); other.q(sql(kind, ids)); held = 1; never[kind].update(ids); continue
            there[kind].update(ids)
        except (OSError, EOFError, RuntimeError) as e:
            with lock: unsure[kind].append(ids)
            if isinstance(e, RuntimeError): print("INFO refused:", e, flush=True); never[kind].difference_update(ids)
            return
def stored(kind):
    if kind == "keys": got = [int(r["key"][1:]) for r in rows("SELECT key FROM pairs")]
    elif kind == "documents": got = [int(r["n"]) for r in rows("SELECT n FROM d")]
    else: got = [int(r["n"]) for r in rows("SELECT n FROM t")]
    return got
if __name__ == "__main__":
    shutil.rmtree(W, True); os.makedirs(W + "/d")
    for turn in range(ROUNDS):
        red = PROGRAMS[turn % len(PROGRAMS)]; what = f"round {turn} {os.path.basename(red)}"; p = start(red)
        if turn == 0: [http("/query", {"query": q}) for q in ("CREATE KV pairs", "CREATE DOCUMENT d", "CREATE TABLE t (n INT, u TEXT, pad TEXT)", "CREATE UNIQUE INDEX t_u ON t (u)", "CREATE INDEX t_n ON t (n) USING BTREE")]
        stop = threading.Event(); ts = [threading.Thread(target=client, args=(k, turn + 1, stop)) for k in range(6)]; [t.start() for t in ts]; time.sleep(5 + random.random() * 4); p.kill(); p.wait(); stop.set(); [t.join() for t in ts]
        p = start(red)
        for kind in KINDS:
            got = stored(kind); g = set(got); ok = len(got) == len(g); lost = there[kind] - g; extra = g - there[kind]; half = []
            for ids in unsure[kind]:
                have = g & set(ids); extra -= have
                if have and len(have) != 100: half.append((ids[0], len(have)))
                if len(have) == 100: there[kind].update(ids)
            unsure[kind].clear(); check(f"{what}: {kind}: {len(g)} stored, all confirmed, nothing rolled back or open, no half batch, none twice", ok and not lost and not extra and not half, f"twice {len(got) - len(g)} lost {len(lost)} {sorted(lost)[:3]} extra {len(extra)} {sorted(extra)[:3]} half {half}")
        some = random.sample(sorted(there["keys"]), 40); wrong = [k for k in some if len(rows(f"SELECT key FROM pairs WHERE key = 'k{k}'")) != 1]; check(f"{what}: keys one by one", not wrong, wrong[:5])
        some = random.sample(sorted(there["rows"]), 40); wrong = [k for k in some if len(rows(f"SELECT n FROM t WHERE u = 'u{k}'")) != 1 or len(rows(f"SELECT n FROM t WHERE n = {k}")) != 1]; gone = [k for k in random.sample(sorted(never["rows"]), min(20, len(never["rows"]))) if rows(f"SELECT n FROM t WHERE u = 'u{k}'")]; check(f"{what}: rows through both indexes", not wrong and not gone, (wrong[:5], gone[:5]))
        try: http("/query", {"query": f"INSERT INTO t (n, u) VALUES (-1, 'u{some[0]}')"}); check(f"{what}: UNIQUE", False, "a second value was accepted")
        except urllib.error.HTTPError: check(f"{what}: UNIQUE", True)
        http("/checkpoint", {}); p.send_signal(signal.SIGTERM) if os.name != "nt" else p.kill(); p.wait(180)
    import re; log = re.sub(r"\x1b\[[0-9;]*m", "", open(W + "/log", errors="replace").read()); last = re.findall(r"off_lock_prepared=(\d+) off_lock_consumed=(\d+).*?off_lock_aborted=(\d+)", log); print("PREPARED, USED, THROWN AWAY at the end of some rounds:", last[-3:]); print("FAILURES", bad); sys.exit(bad > 0)
