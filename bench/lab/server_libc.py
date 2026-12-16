"""Compare the two server images on a four-vCPU Linux runner."""
import http.client
import itertools
import json
import multiprocessing
import os
from pathlib import Path
import platform
import subprocess
import sys
import time

PYTHON = "python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
CASES = [("insert", 1, 1000), ("read", 1, 4800), ("read4", 4, 9600), ("mixed4", 4, 4000)]


def query(conn, sql):
    conn.request("POST", "/query", json.dumps({"query": sql}), {"Content-Type": "application/json"})
    with conn.getresponse() as response:
        result = json.load(response)
        if response.status != 200 or not result.get("ok"):
            raise RuntimeError(result)
        return result.get("result")


def insert(conn, key):
    query(conn, f"INSERT INTO probe (id, value) VALUES ({key}, 'v{key}')")


def lookup(conn, key):
    rows = query(conn, f"SELECT value FROM probe WHERE id = {key}")["records"]
    if len(rows) != 1 or rows[0]["values"] != {"value": f"v{key}"}:
        raise RuntimeError((key, rows))


def connect():
    return http.client.HTTPConnection("127.0.0.1", 5000, timeout=15)


def worker(case, worker_id, clients, count):
    conn = connect()
    for i in range(50):
        lookup(conn, i)
    times = []
    cpu = time.process_time()
    start = time.perf_counter_ns()
    for i in range(worker_id, count, clients):
        before = time.perf_counter_ns()
        if case == "insert":
            insert(conn, 200 + i)
        elif case == "mixed4" and (i // clients + worker_id) % 10 == 0:
            insert(conn, 1200 + (i // (10 * clients)) * clients + worker_id)
        else:
            lookup(conn, i * 137 % 1200)
        times.append(time.perf_counter_ns() - before)
    end = time.perf_counter_ns()
    conn.close()
    return start, end, times, time.process_time() - cpu


def workload(mode):
    for _ in range(150):
        conn = connect()
        try:
            conn.request("GET", "/health/live")
            with conn.getresponse() as response:
                response.read()
                if response.status == 200:
                    break
        except OSError:
            pass
        conn.close()
        time.sleep(0.1)
    else:
        raise RuntimeError("server did not become ready")
    if mode == "verify":
        for key in range(1600):
            lookup(conn, key)
        return
    query(conn, "CREATE TABLE probe (id INT PRIMARY KEY, value TEXT)")
    for i in range(200):
        insert(conn, i)
        lookup(conn, i)
    conn.close()
    result = {}
    for case, clients, count in CASES:
        with multiprocessing.get_context("fork").Pool(clients) as pool:
            runs = pool.starmap(worker, [(case, n, clients, count) for n in range(clients)])
        seconds = (max(r[1] for r in runs) - min(r[0] for r in runs)) / 1e9
        samples = sorted(t for r in runs for t in r[2])
        result[case] = dict(qps=count / seconds, client_cores=sum(r[3] for r in runs) / seconds)
        for pct in (50, 95, 99):
            result[case][f"p{pct}_ms"] = samples[count * pct // 100 - 1] / 1e6
    print(json.dumps(result))


def docker(*args, data=None):
    return subprocess.check_output(["docker", *args], input=data, timeout=180).decode().strip()


def sample(image, server, client, crash):
    cid = docker("run", "-d", "--network=none", "--cpuset-cpus", server, "--memory=1g",
                 "--memory-swap=1g", "--no-healthcheck", "--read-only", "--tmpfs", "/tmp",
                 "-e", "REDDB_NO_AUTH=true", "-e", "REDDB_AUTH=false", "-e", "REDDB_REQUIRE_AUTH=false",
                 "-e", "REDDB_MEMORY_BUDGET=256MiB", "-e", "REDDB_DURABILITY_MODE=sync", image)
    try:
        def load(mode):
            return docker("run", "--rm", "-i", "--read-only", "--network=container:" + cid,
                          "--cpuset-cpus", client, PYTHON, "python", "-", mode,
                          data=Path(__file__).read_bytes())

        pid = docker("inspect", "-f", "{{.State.Pid}}", cid)
        result = json.loads(load("measure"))
        proc = Path("/proc") / pid
        stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        result["cpu_s"] = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
        for line in (proc / "status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                result["rss_mib"] = int(line.split()[1]) / 1024
        if crash:
            docker("kill", cid)
        else:
            docker("stop", "--time", "30", cid)
        if docker("wait", cid) != ("137" if crash else "0"):
            raise RuntimeError("unexpected server exit")
        docker("start", cid)
        load("verify")
        return result
    finally:
        docker("rm", "-fv", cid)


def main():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) != 4:
        raise RuntimeError(f"expected four CPUs, got {cpus}")
    # Keep sibling threads together so a server core is not shared with the client.
    def siblings(cpu):
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        return path.read_text().strip()

    cpus.sort(key=siblings)
    server = ",".join(map(str, cpus[:2]))
    client = ",".join(map(str, cpus[2:]))
    docker("pull", "-q", PYTHON)
    print(json.dumps(dict(arch=platform.machine(), server=server, client=client)), flush=True)
    for block, order in enumerate(itertools.permutations(["gnu", "musl", "control"])):
        for name in order:
            image = "reddb:musl" if name == "musl" else "reddb:gnu"
            crash = block % 2 == 1
            data = sample(image, server, client, crash)
            print(json.dumps(dict(block=block, name=name, crash=crash, **data)), flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 2:
        workload(sys.argv[1])
    else:
        main()
