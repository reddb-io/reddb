"""killsupd.py ROUNDS PROGRAM...  6 clients update, delete and insert again the rows of one table, some in transactions that are rolled back, one reader holds old versions. Kill, start, compare every row with what was confirmed."""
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
    p = subprocess.Popen([red, "server", "--no-auth", "--path", W + "/d/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env=env | {"RUST_LOG": "info,reddb_server::runtime::mvcc_maintenance=debug,reddb_server::storage::unified::store::impl_pages=debug"} | ({"REDDB_DURABILITY": os.environ["MODE"]} if os.environ.get("MODE") else {}), stdout=log, stderr=log)
    for _ in range(1200):
        if p.poll() is not None: break
        try: http("/query", {"query": "SELECT 1 AS x"}); return p
        except Exception: time.sleep(.1)
    raise SystemExit("does not start: " + open(W + "/log", errors="replace").read()[-1500:])
ROWS, CLIENTS = 60_000, 6; BLOCK = ROWS // CLIENTS; want = {i: 0 for i in range(ROWS)}; maybe = {}; lock = threading.Lock(); done = [0] * CLIENTS; reads = [0, 0]
def client(k, turn, stop):
    r = random.Random(turn * 10 + k); w = Wire(); lo = k * BLOCK; mine = {}
    try:
        while not stop.is_set():
            c = r.random() * (.80 if turn % 2 else 1.0); c = c if not .80 <= c < .94 or r.random() < .05 else .1; i = lo + r.randrange(BLOCK); up = lambda j, n: f"UPDATE t SET n = {n}, u = 'u{j}x{n}' WHERE id = {j}"
            live = [j for j in range(i, min(i + 5, lo + BLOCK)) if want[j] is not None]
            if c < .70:
                if want[i] is None: continue
                mine = {i: want[i] + 1}; todo = [f"UPDATE t SET n = n + 1, u = 'u{i}x{want[i] + 1}' WHERE id = {i}"]
            elif c < .80:
                hi = min(i + 50, lo + BLOCK); mine = {j: want[j] + 1 for j in range(i, hi) if want[j] is not None}; todo = [f"UPDATE t SET n = n + 1 WHERE id >= {i} AND id < {hi}"]
            elif c < .87: mine = {}; todo = ["BEGIN"] + [up(j, 1_000_000 + j) for j in live] + ["ROLLBACK"]
            elif c < .94: mine = {j: want[j] + 1 for j in live}; todo = ["BEGIN"] + [up(j, want[j] + 1) for j in live] + ["COMMIT"]
            elif c < .97: mine = {i: None}; todo = [f"DELETE FROM t WHERE id = {i}"]
            else:
                gone = [j for j in range(i, min(i + 200, lo + BLOCK)) if want[j] is None][:3]
                if not gone: continue
                mine = {j: 7 for j in gone}; todo = ["INSERT INTO t (id, n, u, pad) VALUES " + ",".join(f"({j}, 7, 'u{j}x7', 'again')" for j in gone)]
            for q in todo: w.q(q)
            want.update(mine); mine = {}; done[k] += 1
    except (OSError, EOFError): 
        with lock: maybe.update(mine)
    except RuntimeError as e: check("no statement refused", False, e); 
HELD, LATE = b"checkpoint held writers", b"wrote its pages while writers ran"
def aim():
    """Return shortly after writers were released by a save: True if it had not finished its pages yet."""
    f = open(W + "/log", "rb"); f.seek(0, 2); end = time.time() + 15; text = b""
    while time.time() < end and HELD not in text: text += f.read(); time.sleep(.002)
    if HELD not in text: return False
    time.sleep(random.random() * .15); text += f.read(); return LATE not in text[text.rindex(HELD):]
def reader(stop):
    try:
        w = Wire()
        while not stop.is_set():
            w.q("BEGIN"); first = w.q("SELECT SUM(n) AS s, COUNT(*) AS c FROM t"); time.sleep(1); again = w.q("SELECT SUM(n) AS s, COUNT(*) AS c FROM t"); w.q("COMMIT"); time.sleep(4); cut = lambda b: b[b.index(b'"records"'):] if b'"records"' in b else b
            reads[0] += 1; reads[1] += cut(first) != cut(again)
    except (OSError, EOFError, RuntimeError): pass
if __name__ == "__main__":
    shutil.rmtree(W, True); os.makedirs(W + "/d"); import re; inside = 0
    for turn in range(ROUNDS):
        red = PROGRAMS[turn % len(PROGRAMS)]; what = f"round {turn} {os.path.basename(red)}"; p = start(red)
        if turn == 0:
            for q in ("CREATE TABLE t (id INT PRIMARY KEY, n INT, u TEXT, pad TEXT)", "CREATE UNIQUE INDEX t_u ON t (u)", "CREATE INDEX t_n ON t (n) USING BTREE"): http("/query", {"query": q})
            for a in range(0, ROWS, 1000): http("/query", {"query": "INSERT INTO t (id, n, u, pad) VALUES " + ",".join(f"({i}, 0, 'u{i}x0', '{'x' * 100}')" for i in range(a, a + 1000))})
        done[:] = [0] * CLIENTS; stop = threading.Event(); ts = [threading.Thread(target=client, args=(k, turn + 1, stop)) for k in range(CLIENTS)] + [threading.Thread(target=reader, args=(stop,)) for _ in range(turn % 4 == 3)]; [t.start() for t in ts]; time.sleep(12 + random.random() * 8); inside += turn // len(PROGRAMS) % 2 == 0 and aim() and "old" not in red; p.kill(); p.wait(); stop.set(); [t.join() for t in ts]
        p = start(red); got = {}; twice = 0
        for a in range(0, ROWS, 10_000):
            for r in rows(f"SELECT id, n, u FROM t WHERE id >= {a} AND id < {a + 10_000}"):
                i = int(r["id"]); twice += i in got; got[i] = (int(r["n"]), r["u"])
        wrong = []
        for i in range(ROWS):
            have = got.get(i, (None,))[0]
            if have == want[i]: continue
            if i in maybe and have == maybe[i]: want[i] = have; continue
            wrong.append((i, "has", have, "confirmed", want[i], "in flight", maybe.get(i, "-")))
        maybe.clear(); check(f"{what}: {sum(done)} operations, every row has its last confirmed value", not wrong and not twice, (len(wrong), wrong[:5], "twice", twice))
        n = rows("SELECT COUNT(*) AS c FROM t")[0]["c"]; check(f"{what}: COUNT", int(n) == sum(v is not None for v in want.values()), n)
        some = random.sample([i for i in got], 40); bad_u = [i for i in some if [int(r["id"]) for r in rows(f"SELECT id FROM t WHERE u = '{got[i][1]}'")] != [i]]; check(f"{what}: through the UNIQUE index", not bad_u, bad_u[:5])
        v = got[some[0]][0]; a = sorted(int(r["id"]) for r in rows(f"SELECT id FROM t WHERE n = {v} AND id < 3000")); b = sorted(i for i in got if got[i][0] == v and i < 3000); check(f"{what}: through the BTREE index", a == b, (v, len(a), len(b)))
        http("/checkpoint", {}); p.send_signal(signal.SIGTERM) if os.name != "nt" else p.kill(); p.wait(180)
    log = re.sub(r"\[[0-9;]*m", "", open(W + "/log", errors="replace").read()); gone = [int(x) for x in re.findall(r"removed=(\d+)", log)]; print("REMOVED before saves:", len(gone), "times,", sum(gone), "versions; saves", log.count("checkpoint held writers"), "whole copies", log.count("republishes a whole")); print("KILLED between the release of the writers and the cut:", inside, "of", ROUNDS, "rounds"); print("READER transactions", reads[0], "with two different answers", reads[1]); print("FAILURES", bad); sys.exit(bad > 0)
