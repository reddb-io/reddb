# Test a cold update after the replica received the load incrementally.
import sys, os, time, threading, re
from concurrent.futures import ThreadPoolExecutor
from replica_support import RED, WORK, PRIMARY, REPLICA, ROWS, start, procs, one, used, sql

def change(stmt):
    result = sql(PRIMARY, stmt)
    assert "error" not in result, (stmt[:100], result)

def wait_for(stmt, expected, seconds=600):
    end = time.monotonic() + seconds
    while True:
        actual = one(REPLICA, stmt)
        if actual == expected:
            return
        if time.monotonic() >= end:
            raise AssertionError((stmt, actual, expected))
        time.sleep(.05)

def start_replica():
    start("replica", REPLICA, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{PRIMARY+1}")

reads, errors = [], []
done = threading.Event()
def read():
    while not done.is_set():
        key = (len(reads) * 7919 + 5) % ROWS
        t = time.monotonic()
        row = one(REPLICA, f"SELECT id FROM t WHERE id = {key}")
        reads.append((time.monotonic(), time.monotonic() - t))
        if row != [key]:
            errors.append((key, row))
        time.sleep(.002)

def rss():
    text = open(f"/proc/{procs['replica'].pid}/status").read()
    return {k:int(v)//1024 for k,v in re.findall(r"(VmRSS|VmHWM):\s+(\d+)",text)}

def update(key):
    change(f"UPDATE t SET client = client + 1 WHERE id = {key}")

def verify(keys):
    target = {k:1 for k in keys}
    assert len(target) == len(keys)
    for port in (PRIMARY, REPLICA):
        rows = sql(port, "SELECT id, client FROM t WHERE client <> 0")
        both = [(r["values"]["id"], r["values"]["client"]) for r in rows["result"]["records"]]
        assert len(both) == len(keys) and dict(both) == target, (port, len(both), both[:8])
        assert one(port, "SELECT COUNT(*) AS n FROM t") == [ROWS]
    print("PASS all changed ids, values, and total rows",len(keys),ROWS)

try:
    start("primary", PRIMARY, "--role", "primary")
    change("CREATE TABLE t (id INT PRIMARY KEY, client INT, note TEXT)")
    start_replica()
    wait_for("SELECT COUNT(*) AS n FROM t",[0])
    for i in range(0, ROWS, 500):
        change("INSERT INTO t (id, client, note) VALUES " + ",".join(f"({n},0,'note {n} of a small row')" for n in range(i, i+500)))
        if (i+500)%100000==0:
            wait_for(f"SELECT id FROM t WHERE id = {i+499}",[i+499])
            print("loaded",i+500,rss())
    wait_for("SELECT COUNT(*) AS n FROM t",[ROWS])
    update(1)
    wait_for("SELECT client FROM t WHERE id = 1",[1])
    procs["replica"].kill()
    procs["replica"].wait()
    start_replica()
    wait_for("SELECT client FROM t WHERE id = 1",[1])
    th = threading.Thread(target=read,daemon=True)
    th.start()
    time.sleep(2)
    print("baseline",len(reads),"reads; maximum ms",max(t for _,t in reads)*1000,rss())
    t0 = time.monotonic()
    update(2)
    wait_for("SELECT client FROM t WHERE id = 2",[1])
    t1 = time.monotonic()
    done.set()
    th.join(timeout=20)
    assert not th.is_alive() and not errors,errors[:3]
    during = [t for end,t in reads if end>=t0]
    print("FIRST UPDATE",ROWS,round((t1-t0)*1000,1),"ms;",len(during),"reads; maximum ms",max(during,default=0)*1000,rss())
    # The old server scans all rows on each change. Bound its workload.
    size = 256 if ROWS == 100000 else 64
    keys = [3+i*7919%(ROWS-3) for i in range(size)]
    before = used("replica")
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(update, keys))
    sent = time.monotonic()
    wait_for("SELECT SUM(client) AS n FROM t",[size+2],900)
    duration = time.monotonic() - t0
    print("THROUGHPUT",ROWS,size,"writes in",round(sent-t0,3),"s; applied in",round(duration,3),"s;",round(size/duration,2),"per second including last SUM; replica CPU seconds",round(used("replica")[0]-before[0],3),rss())
    verify([1,2]+keys)
finally:
    done.set()
    for p in procs.values():
        if p.poll() is None:
            p.kill()
        p.wait()
