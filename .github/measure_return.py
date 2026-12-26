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
    fields = ("supervisor_leader_id", "supervisor_term", "node_id", "error")
    return {**{k:info[k] for k in fields if k in info}, "ranges":[{k:r.get(k) for k in ("owner_id", "ownership_epoch", "local_applied_lsn", "owner_applied_lsn", "hot_mirror_states")} for r in info.get("ranges", [])[:3]]}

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

def agreed(c, minimum):
    views = [view(c, n) for n in range(3)]
    if not all(len(info.get("ranges", [])) == 1 for info in views):
        return None
    if len({(info.get("supervisor_leader_id"), info.get("supervisor_term")) for info in views}) != 1:
        return None
    leader = next((v for v in views if v.get("node_id") == v.get("supervisor_leader_id")), None)
    if not leader:
        return None
    r = leader["ranges"][0]
    pos = r.get("owner_applied_lsn", 0)
    if pos < minimum or not ready(r):
        return None
    for info in views:
        local = info["ranges"][0]
        if any(local[k] != r[k] for k in ("range_id", "ownership_epoch", "owner_id")):
            return None
        if int(local.get("local_applied_lsn") or -1) != pos:
            return None
    print("AGREED", leader["node_id"], "local positions", [v["ranges"][0]["local_applied_lsn"] for v in views], flush=True)
    return r

def query(c, n, statement):
    ok, answer = sql(c.ports[n][0], statement, 40)
    assert ok, (n+1, statement, answer[:400])
    return [r.get("values", r) for r in json.loads(answer)["result"]["records"]]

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
            initial = agreed(c, rows)
            if initial:
                break
            assert time.monotonic() < deadline, "copies not ready before the stop"
            time.sleep(.3)
        print("RANGES",str(initial)[:1600],flush=True)
        who = int(initial["owner_id"].split("-")[-1])-1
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
            assert b'commit_uncertain' not in answer and b'timed out' not in answer, answer[:400]
            if elapsed >= show:
                print("REFUSED", round(elapsed, 2), answer[:450], str(status(c, other))[:800], flush=True)
                show = elapsed + 10
            assert elapsed < 100, "no confirmed write after owner stop"
            time.sleep(.2)
        print("WRITE seconds",round(elapsed,3),"attempts",attempt,flush=True)
        for statement in ("UPDATE t SET v = 'changed' WHERE id = 3", "DELETE FROM t WHERE id = 1", "DELETE FROM t WHERE id = 2"):
            ok, answer = sql(c.ports[other][0], statement, 40)
            assert ok, (statement, answer[:400])
        expected = rows - 1
        assert query(c, other, "SELECT COUNT(*) AS total FROM t")[0]["total"] == expected
        changed = f"SELECT id, v FROM t WHERE id IN (1,2,3,{rows+attempt})"
        expected_sample = [(3, "changed"), (rows+attempt, "later")]
        assert sorted((r["id"], r["v"]) for r in query(c, other, changed)) == expected_sample
        before = [len(c.log(n)) for n in range(3)]
        begin = time.monotonic()
        c.start(who)
        while True:
            restored = agreed(c, initial["owner_applied_lsn"]+4)
            if restored and restored["owner_id"] != initial["owner_id"]:
                break
            assert time.monotonic()-begin < 480, "mirror positions never converged"
            time.sleep(.25)
        print("CAUGHT UP seconds",round(time.monotonic()-begin,3),str(restored)[:1300],flush=True)
        for n in range(3):
            for line in c.log(n)[before[n]:].splitlines():
                if any(term in line for term in ("mirror resumed", "self-healing", "reset range rows")):
                    print("METHOD",n+1,line[:450])
            total = query(c, n, "SELECT COUNT(*) AS total FROM t")[0]["total"]
            sample = sorted((r["id"], r["v"]) for r in query(c, n, changed))
            local = query(c, n, "SELECT entities FROM red.collections WHERE name = 't'")
            print("READ",n+1,total,sample,"local catalog",local,flush=True)
            assert (total, sample) == (expected, expected_sample)
    except Exception:
        report(c)
        raise
    finally:
        c.close()

measure()
