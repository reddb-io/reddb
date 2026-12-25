"""b1016_edge.py NAME=PROGRAM...   UPDATE and DELETE of a key range just below and just above one key per 32 rows, one client, nobody else.
A table of 1 million rows (made-up data), saved before the statements; 2 GiB, server on CPUs 0 and 1. TURNS turns, the programs in changing order.
Each turn: a fresh server for each program, 8 UPDATEs of each size in turn, then 2 DELETEs of each size, then the rows and the sum are checked."""
import json, multiprocessing as mp, os, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
sides = [a.split("=", 1) for a in sys.argv[1:]]
ROWS, WIRE, HTTP, TURNS = 1000000, 45798, 45796, int(os.environ.get("TURNS", "3"))
LIMIT = ROWS // 32
SIZES = (LIMIT - 250, LIMIT + 250)
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def load(k):
    os.sched_setaffinity(0, {2, 3}); w = Wire(); w.s.settimeout(300)
    for s in range(k * 500, ROWS, 8 * 500): w.query(frame("INSERT INTO t (id, n, note) VALUES " + ",".join(f"({i}, 0, '{NOTE}')" for i in range(s, s + 500))))
def turn(number, name, red):
    D = tempfile.mkdtemp(prefix="edge-", dir="/tmp"); p = None
    try:
        env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=str(2 << 30), RUST_LOG="info"); log = open(D + "/log", "ab"); t = time.time()
        p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        while True:
            try: w = Wire(); break
            except (OSError, EOFError):
                if time.time() - t > 120 or p.poll() is not None: raise RuntimeError("no start")
                time.sleep(.1)
        w.s.settimeout(300); w.query(frame("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)"))
        many = [mp.Process(target=load, args=(k,)) for k in range(8)]; [x.start() for x in many]; [x.join() for x in many]; assert all(x.exitcode == 0 for x in many), "a load client failed"
        t = time.time()
        while True:
            try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=200).read(); break
            except urllib.error.HTTPError as e:
                if e.code != 503 or time.time() - t > 400: raise
        took, changed = {}, 0
        for k in range(8):
            for size in SIZES if k % 2 == 0 else SIZES[::-1]:
                # Both sizes start at the same places, so half of the statements meet rows that were changed before.
                first = 40000 * (k + 1); t = time.time(); w.query(frame(f"UPDATE t SET n = n + 1 WHERE id >= {first} AND id < {first + size}"))
                took.setdefault(("UPDATE", size), []).append((time.time() - t) * 1e3); changed += size
        total = int(re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT SUM(n) AS total FROM t")))[1]); left = ROWS
        for k in range(2):
            for i, size in enumerate(SIZES):
                first = 500000 + 100000 * k + 40000 * i; t = time.time(); w.query(frame(f"DELETE FROM t WHERE id >= {first} AND id < {first + size}"))
                took.setdefault(("DELETE", size), []).append((time.time() - t) * 1e3); left -= size
        rows = int(re.search(rb'"total":\s*(\d+)', w.query(frame("SELECT COUNT(*) AS total FROM t")))[1])
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()); tier = re.findall(r"storage_tier=\"?(\w+)", text)
        for (kind, size), v in took.items():
            v.sort(); print("EDGE", json.dumps(dict(turn=number, program=name, disk=tier, statement=kind, keys=size, below=size <= LIMIT, p50_ms=round(v[len(v) // 2]), least_ms=round(v[0]), most_ms=round(v[-1]), right=total == changed and rows == left))), flush=True)
        return total == changed and rows == left
    except Exception as e:
        print("EDGEFAIL", name, repr(e)[:700], open(D + "/log", errors="replace").read()[-600:], flush=True); return False
    finally:
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)
good = True
for number in range(1, TURNS + 1):
    for name, red in sides if number % 2 else sides[::-1]: good &= turn(number, name, red)
sys.exit(not good)
