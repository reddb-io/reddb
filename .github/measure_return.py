import json, sys, time, urllib.request
from cluster_speed import Cluster, sql

def view(c, n):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{c.ports[n][0]}/cluster/topology?collection=t", timeout=3) as response:
            return json.load(response)
    except Exception as error:
        return {"error": str(error)}

def status(c, n):
    info = view(c, n)
    fields = ("leader_id", "control_leader_id", "term", "lease_valid", "admitted", "error")
    return {**{k:info[k] for k in fields if k in info}, "ranges":[{k:r.get(k) for k in ("owner_id", "owner_applied_lsn", "hot_mirror_states")} for r in info.get("ranges", [])[:3]]}

def report(c):
    for n in range(3):
        if c.run[n].poll() is None:
            print("NODE", n+1, str(status(c, n))[:1600], flush=True)
        lines = [s for s in c.log(n).splitlines() if any(word in s.lower() for word in ["lead", "vote", "elect", "failover", "refus", "unavail", "self-healing", "mirror resumed", "reset range", "error", "warn"])]
        for line in lines[-10:]:
            print("LOG", n+1, line[:450], flush=True)

def ready(r):
    pos = r.get("owner_applied_lsn", 0)
    states = r.get("hot_mirror_states", [])
    return pos and len(states) == 2 and all(m.get("healthy") and m.get("applied_lsn", -1) >= pos for m in states)

def measure():
    c = Cluster("./red-new", "1")
    try:
        limit = 1_000_000
        rows = limit - 1_000  # Include every attempted insert after the stop.
        begin = time.monotonic()
        for first in range(1, rows + 1, 1000):
            batch = ",".join(f"({i}, 'a value of about forty characters, no more')" for i in range(first, min(first + 1000, rows + 1)))
            ok, answer = sql(c.ports[0][0], "INSERT INTO t (id, v) VALUES " + batch)
            assert ok, answer[:300]
        print("LOAD seconds", round(time.monotonic()-begin, 3), flush=True)
        deadline = time.monotonic()+45
        while True:
            ranges = view(c, 0).get("ranges", [])
            if ranges and all(ready(r) for r in ranges):
                break
            assert time.monotonic() < deadline, "copies not ready before the stop"
            time.sleep(.3)
        print("RANGES",len(ranges),str(ranges[:1])[:1600],flush=True)
        who = int(ranges[0]["owner_id"].split("-")[-1])-1
        assert who in range(3)
        other = (who+1)%3
        print("STOP OWNER",who+1,flush=True)
        c.kill(who)
        begin = time.monotonic()
        attempt, show = 0, 0
        while True:
            if rows + attempt >= limit:
                raise RuntimeError('insert budget exhausted')
            attempt += 1
            ok, answer = sql(c.ports[other][0], f"INSERT INTO t (id, v) VALUES ({rows+attempt}, 'later')", 20)
            elapsed = time.monotonic()-begin
            if ok:
                break
            if elapsed >= show:
                print("REFUSED", round(elapsed, 2), answer[:450], str(status(c, other))[:800], flush=True)
                show = elapsed + 10
            assert elapsed < 100, "no confirmed write after owner stop"
            time.sleep(.2)
        print("WRITE seconds",round(elapsed,3),"attempts",attempt,flush=True)
        before = [len(c.log(n)) for n in range(3)]
        begin = time.monotonic()
        c.start(who)
        while True:
            info = view(c, other)
            ranges = info.get("ranges", [])
            if ranges and all(ready(r) and r.get("owner_id") != f"node-{who+1}" for r in ranges):
                break
            assert time.monotonic()-begin < 480, "mirror positions never converged"
            time.sleep(.25)
        print("CAUGHT UP seconds",round(time.monotonic()-begin,3),str(ranges[0])[:1300],flush=True)
        for n in range(3):
            for line in c.log(n)[before[n]:].splitlines():
                if any(term in line for term in ("mirror resumed", "self-healing", "reset range rows")):
                    print("METHOD",n+1,line[:450])
            ok, answer = sql(c.ports[n][0],"SELECT COUNT(*) AS total FROM t",20)
            assert ok, answer[:350]
            row = json.loads(answer)["result"]["records"][0]
            total = row.get("values",row)["total"]
            print("READ",n+1,total,flush=True)
            assert total >= rows + 1
    except Exception:
        report(c)
        raise
    finally:
        c.close()

measure()
