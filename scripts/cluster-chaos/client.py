"""In-cluster workload. Each invocation uses a fresh database and independent evidence."""

import concurrent.futures
import hashlib
import http.client
import json
import sys
import threading
import time
import traceback
from collections import Counter
from pathlib import Path

import native

NODES = (1, 2, 3)
ROWS = 1_000
SIZE = 100_000
config = json.loads(Path("config").read_bytes())
name, gap_ms = sys.argv[1], int(sys.argv[2])
clock = time.perf_counter
start = clock()
lock = threading.Lock()
live = {}
stop = threading.Event()
issues = []
cycles = []
seen = 0
result = dict(name=name, issues=issues, cycles=cycles, errors=0, confirmed=0,
              checks=0, restart_checks=0, replays=0, native_queries=0)


def event(stage, **fields):
    with lock:
        print(json.dumps(dict(stage=stage, run=name, seconds=clock() - start,
                              utc=time.time(), **fields)), flush=True)


def call(node, path, data=None, control=False, timeout=20):
    connection = http.client.HTTPConnection(config["nodes"][node - 1], 8080 if control else 5000,
                                            timeout=timeout)
    headers = {"Content-Type": "application/json"}
    if control:
        headers["X-Lab"] = config["secret"]
    try:
        connection.request("GET" if data is None else "POST", path, body=data, headers=headers)
        response = connection.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError(f"node-{node} {path} HTTP {response.status}: {body[:220]!r}")
        return body
    finally:
        connection.close()


def admin(node, task, **params):
    data = json.dumps(dict(case=name, **params)).encode()
    return json.loads(call(node, "/" + task, data, control=True))


def each(nodes, fn):
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        return dict(zip(nodes, pool.map(fn, nodes)))


def wait(fn, reason):
    deadline = clock() + 80
    last = None
    while clock() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (OSError, http.client.HTTPException, RuntimeError, ValueError) as exc:
            last = exc
        time.sleep(0.12)
    raise TimeoutError(reason) from last


def ready(node, path="/health/ready"):
    call(node, path, timeout=1)
    return True


def topology(node, *, with_lsn=False):
    state = json.loads(call(node, "/cluster/topology?collection=movimentos_part", timeout=1.2))
    assert state["cluster_id"] == name and state["node_id"] == f"node-{node}"
    ranges = sorted((r["range_id"], r["owner_id"], r["ownership_epoch"], sorted(r["hot_mirror_replicas"]))
                    for r in state["ranges"] if r["collection"] == "movimentos_part")
    view = dict(leader=state["supervisor_leader_id"], term=state["supervisor_term"],
                admitted=state["admitted"], lease=state["lease_valid"],
                healed=state["healed_ranges_total"], ranges=ranges)
    if with_lsn:
        marks = {r["range_id"]: r["local_applied_lsn"] for r in state["ranges"]
                 if r["collection"] == "movimentos_part"}
        assert len(marks) == len(ranges)
        assert all(v is None or (isinstance(v, str) and v.isdecimal()) for v in marks.values())
        view["lsn"] = marks
    return view


def agreed(members=None):
    return common_view(each(sorted(live if members is None else members), topology))


def common_view(views):
    view = next(iter(views.values()))
    known = {f"node-{i}" for i in views}
    if view["leader"] not in known or len(view["ranges"]) != 12:
        return False
    for state in views.values():
        if not state["admitted"] or not state["lease"]:
            return False
        if any(state[k] != view[k] for k in ["leader", "term", "ranges"]):
            return False
    for _, owner, _, mirrors in view["ranges"]:
        if owner not in known or (len(known) == 3 and {owner, *mirrors} != known):
            return False
    return view


def current_leader():
    views = each(NODES, topology)
    votes = Counter((s["leader"], s["term"]) for s in views.values() if s["admitted"] and s["lease"])
    (leader, term), count = votes.most_common(1)[0]
    assert count >= 2 and leader in ("node-1", "node-2", "node-3")
    node = int(leader[-1])
    assert views[node]["leader"] == leader and views[node]["term"] == term and views[node]["lease"]
    return node, views


def watch(node):
    prior = None
    while not stop.is_set():
        try:
            view = topology(node)
        except Exception as exc:
            view = dict(unavailable=type(exc).__name__)
        if view != prior:
            event("change", node=node, **view)
            prior = view
        stop.wait(0.25)


def submit(node, body):
    data = call(node, "/query", body, timeout=30)
    received = clock()
    reply = json.loads(data)
    if reply.get("error") or reply.get("ok") is False or "result" not in reply:
        raise RuntimeError(str(reply)[:220])
    return reply, received


def encode(sql):
    return json.dumps(dict(query=sql)).encode()


def values(node, sql):
    return [row["values"] for row in submit(node, encode(sql))[0]["result"]["records"]]


def payload(key):
    return hashlib.shake_256(f"movimento-{key}".encode()).hexdigest(SIZE // 2)


def batch(keys):
    rows = ",".join(f"({k},'{payload(k)}')" for k in keys)
    return encode("INSERT INTO movimentos_part (id,conteudo) VALUES " + rows + " ON CONFLICT (id) DO NOTHING")


def send(node, keys, body, expected, stage="ack", when=None, cycle=0):
    global seen
    sent = clock()
    reply, received = submit(node, body)
    affected = reply.get("affected_rows", 0)
    elapsed = received - when if when is not None else None
    event(stage, node=node, cycle=cycle, first=keys[0], last=keys[-1], expected=expected,
          affected=affected, sha=hashlib.sha256(body).hexdigest(), latency=received-sent,
          kill_to_ack=elapsed, kill_to_post=sent-when if when is not None else None)
    assert affected == expected, (stage, keys[0], affected, expected)
    if stage == "ack":
        seen = result["confirmed"] = keys[-1]
    if stage == "replay":
        result["replays"] += 1
    return elapsed


def insert(end, cycle):
    for first in range(seen + 1, end + 1, 9):
        keys = range(first, min(first + 9, end + 1))
        via = sorted(live)[((first - 1) // 9) % len(live)]
        send(via, keys, batch(keys), 2 if first == 1 else len(keys), cycle=cycle)
        if first == 1:
            send(3, keys, batch(keys), 0, "replay")


def verify(node, stage):
    rows = values(node, "SELECT id FROM movimentos_part LIMIT 2000")
    actual = Counter(int(row["id"]) for row in rows)
    wanted = set(range(1, seen + 1))
    missing = sorted(wanted - actual.keys())
    extra = sorted(actual.keys() - wanted)
    duplicates = len(rows) - len(actual)
    bad = []
    checked = 0
    if stage in ("disk", "restart"):
        for low in range(1, seen + 1, 24):
            high = min(seen, low + 23)
            sql = f"SELECT id,conteudo FROM movimentos_part WHERE id >= {low} AND id <= {high}"
            records = values(node, sql)
            expected = {k: payload(k) for k in range(low, high + 1)}
            if len(records) != len(expected) or {int(r["id"]): r["conteudo"] for r in records} != expected:
                bad.append(low)
            checked += len(records)
    else:
        for key in (seen, 2, 3, 6, 7):
            records = values(node, f"SELECT conteudo FROM movimentos_part WHERE id = {key}")
            if len(records) != 1 or records[0]["conteudo"] != payload(key):
                bad.append(key)
    event(stage, node=node, expected=seen, count=len(rows), missing=missing[:20],
          extra=extra[:20], duplicates=duplicates, bad=bad[:20], checked=checked)
    assert not (missing or extra or duplicates or bad), (stage, node, "content mismatch")
    if stage == "disk":
        result["checks"] += checked
    if stage == "restart":
        result["restart_checks"] += checked


def boot(node, task="launch"):
    live[node] = admin(node, task)["pid"]
    event(task, node=node, pid=live[node])


def kill(node, cycle=0):
    when = clock()
    event("stop-command", node=node, cycle=cycle)
    response = admin(node, "kill", pid=live[node])
    assert response["exit"] == -9
    del live[node]
    event("kill", node=node, cycle=cycle, **response)
    return when


def read_native(node, phase):
    native.check(values, event, node, phase)
    with lock:
        result["native_queries"] += len(native.TABLES) * 3


def native_workload():
    for ddl, _, _, _ in native.TABLES.values():
        submit(1, encode("CREATE " + ddl))
    for _, statement, _, _ in native.TABLES.values():
        submit(1, encode(statement))
    time.sleep(1.5)
    each(NODES, lambda node: read_native(node, "cluster"))
    submit(1, encode(native.MORE_NODES))
    time.sleep(2)
    each(NODES, lambda node: read_native(node, "after"))


def wait_for_local_copies(healed):
    limit = result["catchup_limit_s"] = 80
    previous = None
    while True:
        # Retry incomplete copies only. An HTTP or query error fails the case.
        views = each(NODES, lambda i: topology(i, with_lsn=True))
        agreement = common_view(views)
        marks = {f"node-{i}": view["lsn"] for i, view in views.items()}
        pending = []
        if agreement:
            for rid, owner, epoch, _ in agreement["ranges"]:
                target = marks[owner][rid]
                copies = {node: values[rid] for node, values in marks.items()}
                if target is None or any(lsn != target for lsn in copies.values()):
                    pending.append(dict(range=rid, owner=owner, epoch=epoch, copies=copies))
        elapsed = clock() - healed
        state = (bool(agreement), pending)
        if state != previous:
            event("catchup", agreed=bool(agreement), pending=pending, elapsed_s=elapsed, limit_s=limit)
            previous = state
        if elapsed >= limit:
            raise TimeoutError(f"local copies did not converge within {limit}s")
        if agreement and not pending:
            result["catchup_s"] = elapsed
            event("caught-up", elapsed_s=elapsed, marks=marks)
            return
        time.sleep(0.12)


def partition():
    initial = range(1, 10)
    send(1, initial, batch(initial), 9)
    leader, views = current_leader()
    pair = tuple(i for i in NODES if i != leader)

    def links(split):
        actual = each(NODES, lambda i: admin(i, "links", pid=live[i]))
        expected = {i: [j for j in NODES if i != j and (not split or leader not in (i, j))]
                    for i in NODES}
        event("links", split=split, reachable=actual)
        return actual == expected

    def fenced():
        majority = agreed(pair)
        if not majority or majority["term"] <= views[leader]["term"]:
            return False
        return majority if not topology(leader)["lease"] else False

    wait(lambda: links(False), "connectivity before partition")
    event("isolate", leader=leader, term=views[leader]["term"])
    each(NODES, lambda i: admin(i, "isolate", leader=leader, pid=live[i]))
    assert links(True), "gRPC relays failed to isolate the leader"
    event("elected", **wait(fenced, "majority election and minority lease expiry"))
    keys = range(10, 19)
    send(pair[0], keys, batch(keys), 9)
    verify(pair[1], "majority")
    try:
        submit(leader, batch(range(19, 28)))
    except RuntimeError as exc:
        event("refusal", node=leader, error=str(exc))
        if not any(term in str(exc).lower() for term in ("lease", "fenced", "write quorum")):
            raise
        result["refusal"] = str(exc)
    else:
        raise AssertionError("isolated member acknowledged a write")
    assert links(True) and fenced()
    event("heal")
    each(NODES, lambda i: admin(i, "heal", pid=live[i]))
    wait(lambda: links(False), "connectivity after partition")
    event("healed", **wait(agreed, "three-member convergence"))
    healed = clock()
    for i in NODES:
        verify(i, "rejoin")
    wait_for_local_copies(healed)


def workload():
    seed = [1, 2, 5, 6, 7, 8, 9]
    send(2, seed, batch(seed), 7, "seed")
    loading = clock()
    insert(ROWS, 0)
    result["load_s"] = clock() - loading
    for node in NODES:
        verify(node, "initial-audit")
        threading.Thread(target=watch, args=(node,), daemon=True).start()
    replays = [range(1, 10)]
    rejoined = None
    for cycle in (1, 2):
        if cycle == 2:
            deadline = rejoined + gap_ms / 1000
            time.sleep(max(0, deadline - clock() - 1.3))
        current = current_leader()[0]
        target = next(i for i in (2, 3, 1) if i != current) if cycle == 1 else current
        survivors = sorted(set(NODES) - {target})
        each(survivors, lambda node: admin(node, "pressure", cycle=cycle))
        end = seen + 90
        keys = range(seen + 1, seen + 10)
        body = batch(keys)
        via = survivors[(seen // 9) % 2]
        if cycle == 2:
            time.sleep(max(0, deadline - clock() - 0.05))
        leader, views = current_leader()
        event("before-kill", cycle=cycle, leader=leader, views=views)
        assert (leader == target) == (cycle == 2)
        if cycle == 2:
            time.sleep(max(0, deadline - clock()))
        when = kill(target, cycle)
        elapsed = send(via, keys, body, 9, when=when, cycle=cycle)
        gap = when - rejoined if cycle == 2 else None
        cycles.append(dict(role="replica" if cycle == 1 else "leader", target=target,
                           ready_gap=gap, ack=elapsed, cpu=None))
        if elapsed >= 2:
            issues.append(f"cycle {cycle} reached {elapsed:.6f} s")
        if gap is not None and gap > gap_ms / 1000 + 0.1:
            issues.append(f"late injection at {gap:.6f} s")
        replays.append(keys)
        send(next(i for i in survivors if i != via), keys, body, 0, "replay", cycle=cycle)
        insert(end, cycle)
        event("two-node", **wait(agreed, "two-node convergence"))
        for node in survivors:
            verify(node, "down")
        boot(target)
        wait(lambda: ready(target), "rejoin")
        rejoined = clock()
        event("ready", cycle=cycle, node=target)
        verify(target, "first-ready")
        if cycle == 2:
            wait(agreed, "placement after rejoin")
            time.sleep(15)
            event("end-placement", **wait(agreed, "stabilization"))
        if cycle == 2 or gap_ms == 2688:
            for node in NODES:
                verify(node, "visible")
    for keys in replays:
        send(target, keys, batch(keys), 0, "replay")
    assert seen == ROWS + 180 and result["replays"] == 6
    samples = each(NODES, lambda node: admin(node, "samples"))
    event("pressure", nodes=samples)
    for cycle, drop in enumerate(cycles, 1):
        active = {i: s[str(cycle)] for i, s in samples.items() if str(cycle) in s}
        assert set(active) == set(NODES) - {drop["target"]}
        drop["cpu"] = min(s["cpu_pct"] for s in active.values())
        if drop["cpu"] < 95 or any(s["duration"] < 9.9 for s in active.values()):
            issues.append(f"insufficient CPU pressure in cycle {cycle}")


def record_error(phase, error):
    issues.append(f"{phase}: {type(error).__name__} {str(error)[:250]}")
    result["errors"] += 1
    event("error", error=issues[-1])
    traceback.print_exc()


def audit():
    # Kill all three before any process can use a live neighbor to repair.
    each(NODES, kill)
    event("all-stopped")
    for node in NODES:
        boot(node, "audit")
        try:
            wait(lambda: ready(node, "/health"), "standalone recovery")
            if name == "native":
                read_native(node, "disk")
            else:
                verify(node, "disk")
        except Exception as exc:
            record_error("disk", exc)
        finally:
            kill(node)
    if name == "native":
        assert result["native_queries"] == 162
        return

    each(NODES, boot)
    wait(lambda: all(ready(i) for i in NODES), "full restart")
    event("restarted", **wait(agreed, "full cluster convergence"))
    for node in NODES:
        verify(node, "restart")
    assert result["checks"] == result["restart_checks"] == seen * 3


try:
    event("setup", rows=18 if name == "partition" else ROWS, size=SIZE, gap_ms=gap_ms)
    states = each(NODES, lambda i: admin(i, "init"))
    event("status", nodes=states)
    assert all(s["sha"] == config["sha"] and s["cpu"] == "200000 100000" for s in states.values())
    each(NODES, boot)
    wait(lambda: all(ready(i) for i in NODES), "initial readiness")
    submit(1, encode("CREATE TABLE movimentos_part (id BIGINT PRIMARY KEY, conteudo TEXT) PARTITION BY HASH (id)"))
    event("initial", **wait(agreed, "placement"))
    if name == "native":
        native_workload()
    elif name == "partition":
        partition()
    else:
        workload()
    stop.set()
    audit()
except Exception as exc:
    record_error("client", exc)
finally:
    stop.set()
    each(tuple(live), kill)
    event("done", result=result)
