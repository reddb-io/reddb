"""Linux pod workload. Keep benchmark timing and all HTTP traffic off the controller."""
import base64
import hashlib
import http.client
import itertools
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import ExitStack, contextmanager

ROOT = Path.cwd()
ORDERS = list(itertools.permutations("ABC"))
FIELDS = ["ops_s"] + [
    prefix + str(q) for prefix in ("p", "planned", "delay") for q in (50, 95, 99, 999)
]


def install(arm, artifact):
    binary = ROOT / arm
    if "url" in artifact:
        with urllib.request.urlopen(artifact["url"], timeout=90) as response, binary.open(
            "xb"
        ) as out:
            while chunk := response.read(1024 * 1024):
                out.write(chunk)
    if hashlib.sha256(binary.read_bytes()).hexdigest() != artifact["sha256"]:
        raise ValueError(f"SHA-256 mismatch for {arm}")
    binary.chmod(0o500)
    version = subprocess.check_output([binary, "--version"], text=True, timeout=15).strip()
    if "url" in artifact and version != "reddb " + artifact["name"][1:]:
        raise ValueError(f"Unexpected release version {version}")
    return version


def request(conn, method, path, data=None):
    conn.request(method, path, data, {"Content-Type": "application/json"})
    response = conn.getresponse()
    body = response.read()
    if response.status != 200:
        raise ValueError(f"{method} {path} returned {response.status}")
    return body.decode()


def seed(conn, directory, tier):
    with (directory / "expected").open("x", encoding="ascii") as out:
        for i in range(64):
            key = f"key{i:02}"
            value = base64.b64encode((f"l2-get-{i:02}-".encode() * 410)[:4096]).decode()
            payload = {"value": value}
            if tier == "l2":
                payload["policy"] = {"l1_admission": "never"}
            reply = request(conn, "PUT", "/cache/ns/bench/" + key, json.dumps(payload))
            if json.loads(reply) != {"ok": True}:
                raise ValueError("Unexpected cache PUT response")
            expected = dict(
                key=key,
                value=value,
                stale=False,
                ttl_ms=None,
                version=None,
                expires_at_unix_ms=None,
                size_bytes=4096,
            )
            print(json.dumps(expected, sort_keys=True, separators=(",", ":")), file=out)


@contextmanager
def server(arm, tier, cores, workers=None):
    env = dict(
        os.environ,
        REDDB_CACHE_BLOB_L1_BYTES_MAX="67108864",
        REDDB_CACHE_BLOB_NAMESPACE_BYTES_MAX="1" if tier == "l2" else "67108864",
        REDDB_HTTP_MAX_HANDLERS="96",
        REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL="64",
        REDDB_DURABILITY="sync",
        REDDB_DURABILITY_MODE="sync",
    )
    if workers is not None:
        env["REDDB_HTTP_EXECUTION_WORKERS"] = str(workers)
    with tempfile.TemporaryDirectory(dir=ROOT) as folder:
        directory = Path(folder)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        cmd = [
            ROOT / arm,
            "server",
            "--http-bind",
            f"127.0.0.1:{port}",
            "--path",
            directory / "data.rdb",
        ]
        log = directory / "startup.log"
        with log.open("wb") as stderr:
            proc = subprocess.Popen(
                cmd,
                cwd=folder,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=stderr,
                preexec_fn=lambda: os.sched_setaffinity(0, cores),
            )
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        try:
            until = time.monotonic() + 20
            while True:
                if proc.poll() is not None:
                    detail = log.read_bytes()[-1024:].decode(errors="replace")
                    raise RuntimeError(
                        f"Server {arm} exited during startup ({proc.returncode}): {detail}"
                    )
                try:
                    conn.connect()
                    break
                except ConnectionRefusedError:
                    if time.monotonic() >= until:
                        raise
                    time.sleep(0.05)
            seed(conn, directory, tier)
            yield proc, conn, directory
        finally:
            conn.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            proc.stdin.close()


def counters(conn, tier, workers=2):
    metrics = request(conn, "GET", "/metrics").splitlines()
    conn.close()

    def read(metric, parse=int):
        return parse(next(line.split()[1] for line in metrics if line.startswith(metric + " ")))

    ns = '{namespace="__all__"'
    if read("reddb_execution_active_limit") != workers:
        raise ValueError(f"Expected {workers} execution workers")
    if read("reddb_cache_blob_l1_entries" + ns + "}") != (64 if tier == "l1" else 0):
        raise ValueError("Unexpected L1 occupancy")
    if tier == "l2" and read("reddb_cache_blob_l2_bytes_in_use" + ns + "}") <= 0:
        raise ValueError("No L2 bytes")
    result = {"evictions": read("reddb_cache_blob_evict_total" + ns + ',reason="capacity"}')}
    for key, name in (
        ("wait", "http_execution_queue_wait_seconds"),
        ("handler", "http_handler_duration_seconds"),
    ):
        label = '{transport="http"}'
        result[key + "_count"] = read(name + "_count" + label)
        seconds = read(name + "_sum" + label, float)
        result[key + "_us"] = round(seconds * 1e6)
    return result


def interval(before, after):
    # Use each histogram's own count. Metrics scrapes can also reach the HTTP handler.
    delta = {key: value - before[key] for key, value in after.items()}
    if min(delta.values()) < 0 or not delta["wait_count"] or not delta["handler_count"]:
        raise ValueError("Missing observations or HTTP counter reset")
    return dict(
        evictions=delta["evictions"],
        admission_us=delta["wait_us"] / delta["wait_count"],
        handler_us=delta["handler_us"] / delta["handler_count"],
    )


def cpu_us(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) * 1e6 / os.sysconf("SC_CLK_TCK")


def quota():
    return dict(line.split() for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines())


def sample(target, tier, rate, count, core, clients=32, workers=2):
    proc, conn, directory = target
    before = counters(conn, tier, workers)
    start = quota()
    cpu = cpu_us(proc.pid)
    args = [ROOT / "paced", str(conn.port), str(count), str(rate), tier, str(clients)]
    output = subprocess.check_output(
        args,
        cwd=directory,
        timeout=90,
        text=True,
        preexec_fn=lambda: os.sched_setaffinity(0, {core}),
    )
    used = cpu_us(proc.pid) - cpu
    end = quota()
    mem = Path(f"/proc/{proc.pid}/smaps_rollup").read_text().splitlines()[1:]
    kib = {line.split()[0]: int(line.split()[1]) for line in mem}
    accounting = interval(before, counters(conn, tier, workers))
    values = output.split()
    if len(values) != len(FIELDS) + 1 or int(values[0]) != count:
        raise ValueError("Invalid GET sample")
    return dict(
        verified=count,
        **accounting,
        anonymous_kib=kib["Anonymous:"],
        rss_kib=kib["Rss:"],
        cpu_us=used / (count + clients * 16),
        throttled_us=int(end["throttled_usec"]) - int(start["throttled_usec"]),
        **dict(zip(FIELDS, map(float, values[1:]))),
    )


def sweep(cores, smoke):
    for block in range(1 if smoke else 4):
        for tier in ("l1", "l2") if block % 2 == 0 else ("l2", "l1"):
            print(f"Sweep {tier} restart {block + 1}", file=sys.stderr, flush=True)
            with ExitStack() as stack:
                targets = {}
                for workers in (2, 3):
                    target = stack.enter_context(server("A", tier, cores[-3:-1], workers))
                    targets[workers] = target
                    sample(target, tier, 0, 256 if smoke else 4096, cores[-1], workers=workers)
                levels = (1, 2, 4, 8, 16, 32, 64)
                for clients in levels if block < 2 else reversed(levels):
                    for rate in (1536, 0) if block % 2 == 0 else (0, 1536):
                        count = 256 if smoke else 2048 if rate else 4096
                        order = (2, 3) if block in (0, 3) else (3, 2)
                        for slot, workers in enumerate(order):
                            row = sample(
                                targets[workers], tier, rate, count, cores[-1], clients, workers
                            )
                            row.update(
                                tier=tier,
                                rate=rate,
                                block=block,
                                slot=slot,
                                workers=workers,
                                clients=clients,
                            )
                            print(json.dumps(row, allow_nan=False), flush=True)


def main(config):
    cores = sorted(os.sched_getaffinity(0))
    if len(cores) < 3:
        raise ValueError("Need two server CPUs and a separate client CPU")
    versions = {arm: install(arm, spec) for arm, spec in config["artifacts"].items()}
    print(
        json.dumps(
            dict(
                versions=versions,
                kernel=platform.release(),
                machine=platform.machine(),
                cpus=cores[-3:],
                quota=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                driver=hashlib.sha256((ROOT / "paced").read_bytes()).hexdigest(),
            )
        ),
        flush=True,
    )
    smoke = config["smoke"]
    if config.get("sweep"):
        return sweep(cores, smoke)
    for rep in range(1 if smoke else 6):
        for tier in ("l1", "l2") if rep % 2 == 0 else ("l2", "l1"):
            print(f"Starting {tier} restart {rep + 1}", file=sys.stderr, flush=True)
            with ExitStack() as stack:
                servers = {}
                for arm in ORDERS[rep]:
                    binary = config["control"] if arm == "C" else arm
                    servers[arm] = stack.enter_context(server(binary, tier, cores[-3:-1]))
                    sample(servers[arm], tier, 0, 256 if smoke else 4096, cores[-1])
                for j in range(1 if smoke else 3):
                    block = rep * 3 + j
                    for rate in (1536, 0) if block % 2 == 0 else (0, 1536):
                        sequence = ORDERS[(block + (0 if rate else 3)) % 6]
                        for slot, arm in enumerate(sequence):
                            count = 256 if smoke else (4096 if rate else 8192)
                            row = sample(servers[arm], tier, rate, count, cores[-1])
                            row.update(tier=tier, rate=rate, block=block, slot=slot, arm=arm)
                            print(json.dumps(row, allow_nan=False), flush=True)


if __name__ == "__main__":
    main(json.loads(base64.b64decode(sys.argv[1])))
