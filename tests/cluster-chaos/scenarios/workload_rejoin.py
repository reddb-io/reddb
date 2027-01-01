from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
import http.client
from threading import Event
import time

from harness import Cluster, EvidenceBundle, Scenario, ServerError, require, wait


SEED_ROWS = 30_000
BATCH = 200


def payload(key):
    if key <= SEED_ROWS:
        return "X" * 950 + f"-{key:06d}"
    return f"live-{key}-" + "X" * 200


def values(key):
    return f"({key},{key % 100},'{payload(key)}')"


def seed_table(cluster):
    for node in cluster.nodes:
        cluster.start(node)
    wait("initial election", lambda: cluster.agreed(initial=True))
    cluster.sql(
        cluster.nodes[0],
        f"CREATE TABLE {cluster.table} (id INT PRIMARY KEY, grp INT, payload TEXT)",
    )
    cluster.converge()
    for batch, first in enumerate(range(1, SEED_ROWS + 1, BATCH)):
        node = cluster.nodes[batch % len(cluster.nodes)]
        rows = ",".join(values(k) for k in range(first, first + BATCH))
        reply = cluster.sql(node, f"INSERT INTO {cluster.table} (id,grp,payload) VALUES {rows}")
        require(reply.get("affected_rows") == BATCH, "seed batch", first, reply.get("affected_rows"))
        cluster.journal.event("write", node=node, first=first, rows=BATCH, outcome="ack")
    cluster.converge()


def compare_rows(rows, last, count):
    seen = set()
    duplicates = changed = unexpected = 0
    for row in rows:
        key = row["id"]
        if type(key) is not int or not 1 <= key <= last:
            unexpected += 1
            continue
        duplicates += key in seen
        seen.add(key)
        changed += row["grp"] != key % 100 or row["payload"] != payload(key)
    missing = sorted(set(range(1, last + 1)) - seen)
    return dict(
        count=count, missing=len(missing), sample_missing=missing[:5],
        changed=changed, duplicates=duplicates, unexpected=unexpected,
        ok=count == last and not (missing or changed or duplicates or unexpected),
    )


def count_rows(cluster, node):
    reply = cluster.sql(node, f"SELECT COUNT(*) AS cnt FROM {cluster.table}", timeout=30)
    return reply["result"]["records"][0]["values"]["cnt"]


def inspect_copy(cluster, node, last):
    def scan():
        for first in range(1, last + 1, 3000):
            reply = cluster.sql(
                node, f"SELECT id,grp,payload FROM {cluster.table} "
                f"WHERE id >= {first} AND id < {first + 3000}", timeout=30,
            )
            for record in reply["result"]["records"]:
                yield record["values"]

    return compare_rows(scan(), last, count_rows(cluster, node))


def audit(cluster, phase, nodes, last, metrics):
    reports = metrics.setdefault(phase, {})
    for node in nodes:
        try:
            reports[node] = inspect_copy(cluster, node, last)
        except (OSError, http.client.HTTPException, ServerError, AssertionError) as exc:
            reports[node] = dict(ok=False, error=str(exc)[:500])
        cluster.journal.event("audit", phase=phase, node=node, **reports[node])
    return all(report["ok"] for report in reports.values())


def live_writes(cluster, pair, attempted, returned, abort):
    key = SEED_ROWS + 1
    deadline = time.monotonic() + 90
    while not abort.is_set() and time.monotonic() < deadline:
        after_return = returned.is_set()
        node = pair[key % len(pair)]
        sql = (f"INSERT INTO {cluster.table} (id,grp,payload) VALUES {values(key)} "
               "ON CONFLICT (id) DO NOTHING")
        if not attempted.is_set():
            cluster.journal.event("write_during_replacement", node=node, key=key)
            attempted.set()
        try:
            reply = cluster.sql(node, sql, timeout=8)
        except (OSError, http.client.HTTPException, ServerError) as exc:
            cluster.journal.record(key, payload(key), "uncertain", node=node, error=str(exc)[:300])
            if (isinstance(exc, ServerError) and exc.status == 400
                    and "expected range " not in str(exc)):
                return key - 1, str(exc)[:300]
            abort.wait(0.05)
            continue
        rows = reply.get("affected_rows")
        require(rows == 1 or (rows == 0 and key in cluster.journal.operations),
                "unexpected live write result", key, rows)
        cluster.journal.record(key, payload(key), "ack", node=node)
        if after_return:
            return key, None
        key += 1
        abort.wait(0.01)
    return key - 1, "no acknowledged live write after rejoin"


def replace_owner(cluster, owner, delayed, metrics):
    pair = tuple(n for n in cluster.nodes if n != owner)
    attempted, returned, abort = Event(), Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        start = time.monotonic()
        cluster.stop(owner, require_alive=True)
        (cluster.root / owner).rename(cluster.root / "old-disk")
        writer = pool.submit(live_writes, cluster, pair, attempted, returned, abort)
        try:
            require(attempted.wait(1), "no write attempted during replacement")
            if delayed:
                promoted = wait("survivors own all ranges", lambda: cluster.agreed(pair))
                cluster.journal.event("promoted", ranges=promoted["ranges"])
            cluster.start(owner)
            wait("replacement listening", lambda: cluster.request(owner, "/health", timeout=0.1),
                 interval=0.01)
            elapsed = (time.monotonic() - start) * 1000
            metrics["listener_ms"] = round(elapsed, 3)
            cluster.journal.event("blank_return", node=owner, listener_ms=metrics["listener_ms"])
            try:
                wait("members agree after rejoin", cluster.agreed, seconds=60)
            except TimeoutError:
                metrics["agreement_timeout"] = True
            returned.set()
            last, error = writer.result()
            if error:
                metrics["write_error"] = error
        finally:
            abort.set()
    metrics["live_acked"] = last - SEED_ROWS
    require(delayed or elapsed < cluster.failover_ms, "missed rapid return window", elapsed)
    return last, start


def exercise(cluster, delayed, metrics):
    seed_table(cluster)
    metrics["seed_acked"] = SEED_ROWS
    require(audit(cluster, "before", cluster.nodes, SEED_ROWS, metrics), "seed verification")
    state = cluster.converge()
    owners = {span["owner_id"] for span in state["ranges"].values()}
    candidates = owners - {state["supervisor_leader_id"]}
    require(candidates, "no non-leader owns a range")
    owner = max(candidates)
    metrics["replaced"] = owner
    last, start = replace_owner(cluster, owner, delayed, metrics)
    counts = metrics["first_counts"] = {}
    for node in cluster.nodes:
        state = cluster.topology(node)
        cluster.journal.event("rejoined", node=node, ranges=state["ranges"])
        try:
            counts[node] = count_rows(cluster, node)
        except ServerError as exc:
            cluster.journal.event("read_refused", node=node, status=exc.status, code=exc.code)
    try:
        cluster.converge()
        metrics["recovery_ms"] = (time.monotonic() - start) * 1000
    except TimeoutError:
        metrics["convergence_timeout"] = True
    online = audit(cluster, "online", cluster.nodes, last, metrics)
    for node in cluster.nodes:
        cluster.stop(node, require_alive=True)
    for node in cluster.nodes:
        cluster.start(node, standalone=True)
        wait("standalone ready", lambda: cluster.request(node, "/health/ready"))
        audit(cluster, "disk", [node], last, metrics)
        cluster.stop(node, require_alive=True)
    require(online, "confirmed data mismatch via cluster", metrics["online"])
    for node in cluster.nodes:
        require(metrics["disk"][node]["ok"], "confirmed data mismatch on disk", node)
    require(all(n == last for n in counts.values()), "partial read during recovery", counts, last)
    require(not metrics.get("write_error"), metrics.get("write_error"))
    require(not metrics.get("agreement_timeout"), "members did not agree after rejoin")
    require(not metrics.get("convergence_timeout"), "replicas did not converge")


def run(case, binary, root, *, seed=None, commit=None):
    with ExitStack() as stack:
        cluster = Cluster(
            binary, root, stack, cluster_id="blank-rejoin", table="bulk_3b",
            ranges_per_collection=12, failover_ms=1500, heartbeat_ms=150,
            lease_window_ms=1300, lease_safety_margin_ms=900, election_timeout_ms=1500,
            extra_env={"REDDB_SUPERVISOR_ELECTION_JITTER_MS": "300"},
        )
        metrics = {}
        error = None
        try:
            exercise(cluster, case == "delayed_blank", metrics)
        except BaseException as exc:
            error = str(exc)
            raise
        finally:
            bundle = EvidenceBundle.from_journal(
                f"rejoin.{case}", cluster.journal, passed=error is None, error=error,
                topology=cluster.topology_metadata(), policy=cluster.policy_metadata(),
                commit=commit, seed=seed, metrics=metrics, recovery_ms=metrics.get("recovery_ms"),
            )
            bundle.write(root / "evidence.json")
        return bundle


SCENARIOS = tuple(
    Scenario(name=f"rejoin.{case}", suite="rejoin", case=case,
             description=description, fn=partial(run, case), ci=False)
    for case, description in (
        ("delayed_blank", "Replace an owner after range transfer under live writes"),
        ("rapid_blank", "Replace an owner before the failover timeout under live writes"),
    )
)
