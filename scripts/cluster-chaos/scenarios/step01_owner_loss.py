from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import time

from harness.client import ServerError, keys, require, wait
from harness.cluster import NODES, Cluster
from harness.journal import EvidenceBundle
from harness.runner import Scenario


def owner_loss(cluster, blank):
    layout = cluster.bootstrap()
    owner, fast, slow = NODES
    span = layout[owner]
    rid = span["range_id"]
    _, key, next_key, lost = keys(span, 4)
    cluster.lost_reply(owner, span, lost)
    before = cluster.topology(slow)["ranges"][rid]["local_applied_lsn"]
    cluster.relays[slow].cut()
    cluster.write(owner, key)
    cluster.stop(owner, require_alive=True)
    marks = {n: cluster.topology(n)["ranges"][rid]["local_applied_lsn"] for n in (fast, slow)}
    cluster.journal.event("owner lost", owner=owner, rid=rid, marks=marks)
    require(marks[slow] == before and int(marks[fast]) > int(before), "fault missed", marks, before)
    cluster.relays[fast].cut()
    wait("isolated stale copy lost its lease", lambda: not cluster.topology(slow)["lease_valid"])
    try:
        rows = cluster.read(slow, f" WHERE id={key}")
    except ServerError as error:
        require((error.status, error.code) == (503, "cluster_unavailable"), error)
        cluster.journal.event("unavailable", error=str(error))
    else:
        raise AssertionError(("uncovered read succeeded", rows))
    recovery_started = time.monotonic()
    cluster.relays[fast].heal()
    cluster.relays[slow].heal()
    survivors = (slow, fast)

    def promoted():
        state = cluster.agreed(survivors)
        if state:
            current = state["ranges"][rid]
            if current["ownership_epoch"] > span["ownership_epoch"]:
                return current

    current = wait("promotion", promoted)
    recovery_ms = (time.monotonic() - recovery_started) * 1000.0
    cluster.journal.event("promoted", span=current)
    cluster.verify(survivors)
    cluster.write(current["owner_id"], next_key)
    cluster.write(fast, keys(layout[fast], 2)[1])
    cluster.verify(survivors)
    if blank:
        (cluster.root / owner).rename(cluster.root / "old-disk")
    cluster.start(owner)
    cluster.converge()
    cluster.verify(NODES)
    cluster.audit()
    return {
        "epochs": {
            "before": {rid: span["ownership_epoch"]},
            "after": {rid: current["ownership_epoch"]},
        },
        "recovery_ms": recovery_ms,
    }


def partition(cluster):
    layout = cluster.bootstrap()
    owner = cluster.topology(NODES[0])["supervisor_leader_id"]
    pair = [n for n in NODES if n != owner]
    span = layout[owner]
    rid = span["range_id"]
    _, pending, stale, good = keys(span, 4)
    before = int(cluster.topology(owner)["ranges"][rid]["local_applied_lsn"])
    for n in pair:
        cluster.relays[n].flow.clear()
    with ThreadPoolExecutor(max_workers=1) as executor:
        flight = executor.submit(
            cluster.write, owner, pending, expected_error=(504, "commit_uncertain")
        )

        def in_flight():
            mark = cluster.topology(owner)["ranges"][rid]["local_applied_lsn"]
            return mark is not None and int(mark) > before and not flight.done()

        try:
            wait("owner applied in-flight write", in_flight, seconds=4)
            cluster.journal.event("partition", owner=owner, key=pending)
            recovery_started = time.monotonic()
            cluster.relays[owner].cut()
            for n in pair:
                cluster.relays[n].cut(cluster.children[owner].pid)
        finally:
            for n in pair:
                cluster.relays[n].flow.set()
        flight.result(timeout=12)

    def fenced():
        state = cluster.agreed(pair)
        if state and not cluster.topology(owner)["lease_valid"]:
            current = state["ranges"][rid]
            if current["ownership_epoch"] > span["ownership_epoch"]:
                return current

    current = wait("majority took ownership and former owner lost its lease", fenced)
    recovery_ms = (time.monotonic() - recovery_started) * 1000.0
    cluster.journal.event("fenced", span=current)
    cluster.write(owner, stale, expected_error=(503, "cluster_unavailable"))
    cluster.write(current["owner_id"], good)
    cluster.verify(pair)
    for gate in cluster.relays.values():
        gate.heal()
    cluster.converge()
    cluster.verify(NODES)
    cluster.audit()
    return {
        "epochs": {
            "before": {rid: span["ownership_epoch"]},
            "after": {rid: current["ownership_epoch"]},
        },
        "recovery_ms": recovery_ms,
    }


def run_step01_case(case, binary, root, *, seed=None, commit=None):
    scenario_name = f"step01.{case}"
    with ExitStack() as stack:
        cluster = Cluster(binary, root, stack)
        try:
            if case == "partition":
                outcome = partition(cluster)
            else:
                outcome = owner_loss(cluster, case == "blank")
        except BaseException as exc:
            bundle = EvidenceBundle.from_journal(
                scenario_name,
                cluster.journal,
                passed=False,
                topology=cluster.topology_metadata(),
                policy=cluster.policy_metadata(),
                commit=commit,
                seed=seed,
                error=str(exc),
            )
            bundle.write(root / "evidence.json")
            raise
        bundle = EvidenceBundle.from_journal(
            scenario_name,
            cluster.journal,
            passed=True,
            topology=cluster.topology_metadata(),
            policy=cluster.policy_metadata(),
            commit=commit,
            seed=seed,
            epochs=outcome.get("epochs"),
            recovery_ms=outcome.get("recovery_ms"),
        )
        bundle.write(root / "evidence.json")
        return bundle


def _make_runner(case):
    def _run(binary, root, *, seed=None, commit=None):
        return run_step01_case(case, binary, root, seed=seed, commit=commit)

    return _run


SCENARIOS = (
    Scenario(
        name="step01.old",
        suite="step01",
        case="old",
        description="Regional owner loss with lagging mirror isolation and old-disk rejoin",
        fn=_make_runner("old"),
        ci=True,
    ),
    Scenario(
        name="step01.blank",
        suite="step01",
        case="blank",
        description="Regional owner loss with lagging mirror isolation and blank-disk rejoin",
        fn=_make_runner("blank"),
        ci=True,
    ),
    Scenario(
        name="step01.partition",
        suite="step01",
        case="partition",
        description="In-flight write during gRPC partition, lease fencing, and recovery",
        fn=_make_runner("partition"),
        ci=True,
    ),
)
