# opentx.py RED DIR OUT [ROUNDS]: the same single updates with a checkpoint after each round; what a transaction left open changes. Counts the whole-table copies.
import json, os, re, subprocess, sys, threading, time, urllib.request
RED, ROOT, OUT = sys.argv[1:4]; ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 8; HTTP, WIRE = 15910, 15911
sys.argv = ["", "0", str(WIRE), str(HTTP), ""]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import load
N, PER, CLIENTS = int(os.environ.get("ROWS", "100000")), int(os.environ.get("PER", "2000")), 16; PAY = "x" * 200
BIG = 20000  # more changed rows than one delta takes: a copy that is right
CASES = {"none": [], "large update": [], "open read": ["BEGIN", "SELECT id FROM big WHERE id = 5"], "open write, other table": ["BEGIN", "UPDATE other SET v = 1 WHERE id = 1"], "open write, one row": ["BEGIN", f"UPDATE big SET v = v + 1 WHERE id = {N}"]}
CASES["large update, open write"] = CASES["open write, one row"]
CASES = {k: v for k, v in CASES.items() if k in os.environ.get("ONLY", ";".join(CASES)).split(";")}
def http(p): urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}{p}", data=b""), timeout=600).read()
def run(case, turn):
    d = f"{ROOT}/{case.replace(' ', '-').replace(',', '')}-{turn}"; os.makedirs(d); log = open(d + "/log", "ab")
    p = subprocess.Popen([RED, "server", "--role", "standalone", "--no-auth", "--http", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--wire-bind", f"127.0.0.1:{WIRE}"], stdout=log, stderr=log)
    for _ in range(200):
        try: urllib.request.urlopen(f"http://127.0.0.1:{HTTP}/health", timeout=5); break
        except OSError: time.sleep(0.1)
    c = load.Wire(); q = lambda s, c=c: c.query(load.frame(s))
    q("CREATE TABLE big (id INT PRIMARY KEY, v INT, pay TEXT)"); q("CREATE INDEX big_v ON big (v) USING BTREE"); q("CREATE TABLE other (id INT PRIMARY KEY, v INT)"); q("INSERT INTO other (id, v) VALUES (1, 0)")
    for a in range(1, N + 1, 500): q("INSERT INTO big (id, v, pay) VALUES " + ",".join(f"({i},{i % 1000},'{PAY}')" for i in range(a, a + 500)))
    http("/checkpoint"); http("/checkpoint"); at = os.path.getsize(d + "/log"); size0 = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs)
    held = load.Wire()
    for s in CASES[case]: q(s, held)
    conns = [load.Wire() for _ in range(CLIENTS)]; times, cps, waits = [], [], []
    def work(k, c, r):
        for j in range(k, PER, CLIENTS):
            t = time.time(); q(f"UPDATE big SET v = v + 1 WHERE id = {(r * PER + j) * 7919 % (N - 1) + 1}", c); waits.append(time.time() - t)
    for r in range(ROUNDS):
        ts = [threading.Thread(target=work, args=(k, c2, r)) for k, c2 in enumerate(conns)]; t = time.time(); [x.start() for x in ts]; [x.join() for x in ts]; times.append(time.time() - t)
        if r == 1 and "large" in case: q(f"UPDATE big SET v = v + 1 WHERE id <= {BIG}")
        t = time.time(); http("/checkpoint"); cps.append(time.time() - t)
    if CASES[case]: q("ROLLBACK", held)
    total = json.loads(re.search(rb'"values":(\{[^}]*\})', q("SELECT SUM(v) AS s FROM big"))[1])["s"]; want = N // 1000 * 999 * 500 + ROUNDS * PER + BIG * ('large' in case)
    text = re.sub(rb"\x1b\[[0-9;]*m", b"", open(d + "/log", "rb").read()[at:]).decode(errors="replace").splitlines(); copies = [l.split('reason="')[-1].split('"')[0] for l in text if ("republishes a whole collection" in l or "copied ahead of its checkpoint" in l) and "collection=big" in l]
    size = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs)
    res = {"case": case, "turn": turn, "rounds": ROUNDS, "copies": len(copies), "reasons": {x: copies.count(x) for x in set(copies)}, "updates_per_s": round(ROUNDS * PER / sum(times)), "checkpoint_ms": [round(x * 1e3) for x in cps], "held_ms": [int(re.search(r"held_ms=(\d+)", l)[1]) for l in text if "checkpoint held writers" in l], "max_wait_ms": round(max(waits) * 1e3), "files_mb": [size0 >> 20, size >> 20], "sum_right": round(float(total)) == want}
    print(json.dumps(res), flush=True); open(OUT, "a").write(json.dumps(res) + "\n"); p.kill(); p.wait(); log.close()
    if os.environ.get("SHOW"): print("\n".join("   " + re.sub(r"^\S+\s+INFO .*?store::", "", l) for l in text if re.search("held writers|catalog barriers|applied cold delta|checkpoint publication", l)), flush=True)
for turn in range(int(os.environ.get("TURNS", "2"))):
    for case in (list(CASES) if turn == 0 else list(CASES)[::-1]): run(case, turn)
