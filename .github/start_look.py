"""start_look.py <red> <with voters: 0 or 1>   Servers of a cluster come back; made-up data, this machine only."""
import json, os, re, shutil, sys, threading, time
import cluster_speed as cs
from concurrent.futures import ThreadPoolExecutor

VOTERS = sys.argv[2] == "1"
plain = cs.subprocess.Popen


def popen(argv, env=None, **more):
    if env is not None and VOTERS:
        env = dict(env, REDDB_CLUSTER_VOTERS="node-1,node-2,node-3", REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c")
    return plain(argv, env=env, **more)


cs.subprocess.Popen = popen
problems = []


def rows(c, n, table="t", timeout=20):
    """The ids that a client at server n reads, or the error."""
    good, body = cs.sql(c.ports[n][0], f"SELECT id FROM {table} LIMIT 1000000", timeout)
    if not good:
        return body.decode("utf8", "replace")[-220:]
    return {r.get("values", r)["id"] for r in json.loads(body)["result"]["records"]}


def until(check, limit):
    begin = time.monotonic()
    while time.monotonic() - begin < limit:
        if check():
            return round(time.monotonic() - begin, 2)
        time.sleep(0.05)
    return None


def write(c, n, first, count, confirmed):
    for k in range(first, first + count):
        if cs.sql(c.ports[n][0], f"INSERT INTO t (id, v) VALUES ({k}, 'new')", 20)[0]:
            confirmed.add(k)


def case(name, red, who, disk, away):
    c = cs.Cluster(red)
    try:
        confirmed = set()
        for k in range(1, 61):
            for _ in range(60):
                if cs.sql(c.ports[k % 3][0], f"INSERT INTO t (id, v) VALUES ({k}, 'old')", 20)[0]:
                    confirmed.add(k)
                    break
                time.sleep(0.25)
        home = c.root / f"node-{who + 1}"
        time.sleep(3)
        if disk == "old":
            c.kill(who)
            shutil.copytree(home, c.root / "saved")
            c.start(who)
            until(lambda: isinstance(rows(c, who), set), 60)
            time.sleep(12)
        for k in range(61, 101):
            for _ in range(60):
                if cs.sql(c.ports[k % 3][0], f"INSERT INTO t (id, v) VALUES ({k}, 'old')", 20)[0]:
                    confirmed.add(k)
                    break
                time.sleep(0.25)
        time.sleep(2)
        c.kill(who)
        if disk != "kept":
            shutil.rmtree(home)
        if disk == "old":
            shutil.copytree(c.root / "saved", home)
        time.sleep(away)
        c.start(who)
        begin, short, opened, errors = time.monotonic(), [], {}, {}
        def read_until_open(n):
            while time.monotonic() - begin < 60:
                got = rows(c, n)
                if isinstance(got, str):
                    errors[re.sub(r"[0-9a-f-]{8,}|\d+", "#", got)[-150:]] = got
                    time.sleep(.1)
                    continue
                if confirmed - got:
                    short.append((n + 1, round(time.monotonic() - begin, 2), len(confirmed - got)))
                opened[n] = round(time.monotonic() - begin, 2)
                return
        with ThreadPoolExecutor(3) as readers:
            list(readers.map(read_until_open, range(3)))
        wrote = until(lambda: all(cs.sql(c.ports[n][0], f"INSERT INTO t (id, v) VALUES ({2000 + n + int(time.monotonic() * 1000) % 10**8 * 10}, 'x')", 5)[0] for n in range(3)), 60)
        for n in range(3):
            write(c, n, 1000 + n * 20, 20, confirmed)
        time.sleep(15)
        lost = [sorted(confirmed - got)[:5] + [len(confirmed - got)] if isinstance(got, set) and confirmed - got else (got if isinstance(got, str) else 0) for got in (rows(c, n) for n in range(3))]
        # Each copy has to hold them too: stop the servers one after the other.
        alone = []
        for gone in range(3):
            c.kill(gone)
            left = [n for n in range(3) if n != gone]
            until(lambda: isinstance(rows(c, left[0], timeout=4), set), 60)
            got = rows(c, left[0])
            alone.append(len(confirmed - got) if isinstance(got, set) else got[-80:])
            c.start(gone)
            until(lambda: isinstance(rows(c, gone, timeout=4), set), 60)
            time.sleep(12)
        fault = len(confirmed) != 160 or bool(short) or any(lost) or any(alone) or wrote is None or len(opened) < 3
        if fault:
            problems.append(name)
        print(f"ROUND {name} server={who + 1} disk={disk} away={away} reads_after={opened} writes_after=+{wrote} confirmed={len(confirmed)} short={short[:4]} lost={lost} alone={alone} {'FAULT' if fault else 'ok'}", flush=True)
        for text in list(errors.values())[:3]:
            print("   said:", text[-200:], flush=True)
        if fault:
            for n in range(3):
                print(f"   log {n + 1}:", "\n      ".join(c.log(n).splitlines()[-12:])[-2500:], flush=True)
    finally:
        c.close()


for node, away in [(0, 10), (0, 0), (2, 2)]:
    case("startup", sys.argv[1], node, "empty", away)
print("SUM faults:", problems, flush=True)
sys.exit(bool(problems))
