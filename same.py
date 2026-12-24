"""8 clients update the SAME few documents (constant value, and n = n + 1): is every document there once, and is every confirmed increment counted?
usage: same.py <red> <seconds>"""
import json, multiprocessing as mp, os, random, re, shutil, subprocess, sys, tempfile, time
RED, SECS = sys.argv[1], float(sys.argv[2]); WIRE, HTTP = 45798, 45796
sys.path.insert(0, os.environ.get("LOAD") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "study-b730", "run")); ARGS = sys.argv; sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
sys.argv = ARGS
N = 20
def client(k, sql, ready, go, q):
    w = Wire(); done = 0; bad = {}; rnd = random.Random(k); ready.release(); go.wait(); end = time.time() + SECS
    while time.time() < end:
        try: w.query(frame(sql.format(id=rnd.randrange(N), v=k))); done += 1
        except RuntimeError as e: m = re.sub(r"\d+", "#", str(e))[:110]; bad[m] = bad.get(m, 0) + 1
    q.put((done, bad))
if __name__ == "__main__":
    D = tempfile.mkdtemp(prefix="same-", dir=os.environ.get("WORK", "D:/temp/reddb-research-claude")); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; log = open(D + "/log", "ab")
    p = subprocess.Popen([RED, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    try:
        for _ in range(120):
            try: w = Wire(); break
            except (OSError, EOFError): time.sleep(.25)
        w.query(frame("SET CONFIG runtime.result_cache.enabled = false"))
        num = lambda sql: [int(float(x)) for x in re.findall(r'"x":\s*(-?[0-9.e+]+)', w.query(frame(sql)).decode(errors="replace"))]
        for index in (False, True):
            for sql in ("UPDATE {t} SET v = {v} WHERE id = {id}", "UPDATE {t} SET n = n + 1 WHERE id = {id}"):
                for t in ("d" + str(int(index)) + str("n + 1" in sql), "t" + str(int(index)) + str("n + 1" in sql)):
                    for s in ("CREATE DOCUMENT " + t if t[0] == "d" else f"CREATE TABLE {t} (id INT, n INT, v INT)",) + ((f"CREATE INDEX {t}_id ON {t} (id) USING HASH",) if index else ()): w.query(frame(s))
                    w.query(frame(f"INSERT INTO {t} DOCUMENT VALUES " + ",".join(f'({{"id":{i},"n":0,"v":0}})' for i in range(N)) if t[0] == "d" else f"INSERT INTO {t} (id, n, v) VALUES " + ",".join(f"({i},0,0)" for i in range(N))))
                    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=client, args=(k, sql.replace("{t}", t), ready, go, q)) for k in range(8)]; [x.start() for x in ps]; [ready.acquire() for _ in ps]; go.set(); got = [q.get() for _ in ps]; [x.join() for x in ps]
                    done = sum(a for a, _ in got); bad = {}; [bad.__setitem__(m, bad.get(m, 0) + c) for _, b in got for m, c in b.items()]
                    count, total = num(f"SELECT COUNT(*) AS x FROM {t}"), num(f"SELECT SUM(n) AS x FROM {t}")
                    ok = count == [N] and ("n + 1" not in sql or total == [done])
                    print("RIGHT" if ok else "WRONG", "document" if t[0] == "d" else "table   ", "index" if index else "no index", "n = n + 1" if "n + 1" in sql else "constant ", f"confirmed {done}, rows {count} of {N}, sum {total}", bad or "", flush=True)
    finally: p.kill(); p.wait(); log.close(); time.sleep(1); shutil.rmtree(D, True)
