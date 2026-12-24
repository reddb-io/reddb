"""One-row UPDATEs through an index with 1, 2 and 8 clients. Local, loopback, made-up data.
usage: clients.py <red> <rows> <seconds>"""
import json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time
RED, ROWS, SECS = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]); WIRE, HTTP = 45798, 45796
sys.path.insert(0, os.environ.get("LOAD") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "study-b730", "run")); ARGS = sys.argv; sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
sys.argv = ARGS
KINDS = {"documents, index": "d", "table, primary key": "t", "table, index only": "u", "table, range of 1": "t "}
def client(k, name, ready, go, q):
    w = Wire(); out = []; bad = {}; rnd = random.Random(k); ready.release(); go.wait(); end = time.time() + SECS
    while time.time() < end:
        t = time.time()
        try: w.query(frame(f"UPDATE {name.strip()} SET n = n + 1 WHERE id " + (f">= {(r := rnd.randrange(ROWS))} AND id < {r + 1}" if " " in name else f"= {rnd.randrange(ROWS)}"))); out.append(time.time() - t)
        except RuntimeError as e: bad[str(e)[:120]] = bad.get(str(e)[:120], 0) + 1
    q.put((out, bad))
if __name__ == "__main__":
    D = tempfile.mkdtemp(prefix="docupd-", dir=os.environ.get("WORK", "D:/temp/reddb-research-claude")); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    log = open(D + "/log", "ab"); p = subprocess.Popen([RED, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    try:
        for _ in range(120):
            try: w = Wire(); break
            except (OSError, EOFError): time.sleep(.25)
        for s in ("CREATE DOCUMENT d", "CREATE INDEX d_id ON d (id) USING HASH", "CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)", "CREATE TABLE u (id INT, n INT, pad TEXT)", "CREATE INDEX u_id ON u (id) USING HASH"): w.query(frame(s))
        pad = "x" * 100
        for s in range(0, ROWS, 500):
            r = range(s, s + 500); w.query(frame("INSERT INTO d DOCUMENT VALUES " + ",".join(f'({{"id":{i},"n":0,"pad":"{pad}"}})' for i in r)))
            for t in "tu": w.query(frame(f"INSERT INTO {t} (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{pad}')" for i in r)))
        time.sleep(3)
        for kind, name in [(k, n) for k, n in KINDS.items() if len(sys.argv) < 5 or sys.argv[4] in k]:
            for clients in (1, 2, 8):
                ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=client, args=(k, name, ready, go, q)) for k in range(clients)]; [x.start() for x in ps]; [ready.acquire() for _ in ps]; go.set(); got = [q.get() for _ in ps]; [x.join() for x in ps]
                v = sorted(x for o, _ in got for x in o); print(f"{kind:20} {clients} clients: {len(v) / SECS:8.0f}/s  median {v[len(v) // 2] * 1e3:8.2f} ms  longest {v[-1] * 1e3:7.0f} ms", {m: c for _, b in got for m, c in b.items()} or "", flush=True)
    finally: p.kill(); p.wait(); log.close(); time.sleep(1); shutil.rmtree(D, True)
