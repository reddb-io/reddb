#!/usr/bin/env python3
import argparse
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

if os.name == "nt":
    try:
        import psutil
    except ImportError:
        psutil = None


def counters(path, names):
    result = {}
    for line in path.read_text().splitlines():
        key, _, value = line.partition(":")
        if key in names:
            result[key] = int(value.split()[0])
    return result


def linux_memory(proc):
    status = counters(proc / "status", {"VmHWM", "VmRSS", "Threads"})
    try:
        private = counters(proc / "smaps_rollup", {"Private_Clean", "Private_Dirty", "Private_Hugetlb"})
    except (FileNotFoundError, PermissionError):
        private = {}
    return {
        "peak_rss_kib": status["VmHWM"],
        "idle_rss_kib": status["VmRSS"],
        "idle_private_kib": sum(private.values()) if private else None,
        "threads": status["Threads"],
    }


def windows_memory(process):
    info = process.memory_info()
    try:
        private = process.memory_full_info().uss // 1024
    except psutil.AccessDenied:
        private = None
    return {
        "peak_rss_kib": info.peak_wset // 1024,
        "idle_rss_kib": info.rss // 1024,
        "idle_private_kib": private,
        "threads": process.num_threads(),
    }


def idle_resources(server, seconds):
    if os.name == "nt":
        process = psutil.Process(server.pid)

        def cpu_seconds():
            times = process.cpu_times()
            return times.user + times.system
    else:
        proc = Path("/proc") / str(server.pid)
        hz = os.sysconf("SC_CLK_TCK")

        def cpu_seconds():
            fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
            return (int(fields[11]) + int(fields[12])) / hz

    initial = cpu_seconds()
    start = time.perf_counter()
    time.sleep(seconds)
    if server.poll() is not None:
        raise RuntimeError(f"red exited during sampling with code {server.returncode}")
    used = cpu_seconds() - initial
    elapsed = time.perf_counter() - start
    return {
        "idle_seconds": round(elapsed, 3),
        "idle_cpu_pct_one_core": round(100 * used / elapsed, 3),
        **(windows_memory(process) if os.name == "nt" else linux_memory(proc)),
    }


def request(port, path, body=None, token=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    headers = {} if body is None else {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        if body is None:
            connection.request("GET", path, headers=headers)
        else:
            connection.request("POST", path, json.dumps(body), headers)
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"{path} returned HTTP {response.status}")
        return json.load(response)
    finally:
        connection.close()


def wait_for_listener(server, log):
    deadline = time.monotonic() + 60
    with log.open("rb") as stream:
        while time.monotonic() < deadline:
            if server.poll() is not None:
                raise RuntimeError(f"red exited during startup with code {server.returncode}")
            offset = stream.tell()
            line = stream.readline()
            if not line.endswith(b"\n"):
                stream.seek(offset)
                time.sleep(0.002)
                continue
            try:
                fields = json.loads(line).get("fields", {})
            except json.JSONDecodeError:
                continue
            if fields.get("message") == "listener online" and fields.get("transport") == "http":
                host, port = fields["bind"].rsplit(":", 1)
                if host != "127.0.0.1" or not 0 < int(port) < 65536:
                    raise RuntimeError("expected a loopback HTTP listener")
                return int(port)
    raise TimeoutError("red did not report an HTTP listener within 60 seconds")


def authenticated_query(port, token):
    query = request(port, "/query", {"query": "SELECT 42 AS answer"}, token)
    records = query.get("result", {}).get("records", [])
    if (query.get("ok") is not True or len(records) != 1
            or records[0]["values"].get("answer") != 42):
        raise RuntimeError("authenticated SELECT returned an unexpected result")


def query_sample(port, token, count):
    if not count:
        return {}
    seconds = []
    start = previous = time.perf_counter()
    for _ in range(count):
        authenticated_query(port, token)
        now = time.perf_counter()
        seconds.append(now - previous)
        previous = now
    seconds.sort()
    return {
        "sequential_queries": count,
        "queries_per_second": round(count / (previous - start), 3),
        "query_p99_ms": round(seconds[math.ceil(count * 0.99) - 1] * 1000, 3),
    }


def topology_sample(port, token):
    sample = {}
    for phase in ("first", "repeat"):
        start = time.perf_counter()
        graph = request(port, "/v1/topology/graph", token=token)
        elapsed = time.perf_counter() - start
        nodes = graph.get("nodes") if isinstance(graph, dict) else None
        metadata = graph.get("metadata") if isinstance(graph, dict) else None
        if (not isinstance(nodes, list) or len(nodes) != 1 or not isinstance(nodes[0], dict)
                or not isinstance(metadata, dict)):
            raise RuntimeError(f"invalid {phase} topology graph")
        node = nodes[0]
        version = metadata.get("graph_version")
        status = metadata.get("cache_status")
        if (node.get("kind") != "primary" or node.get("healthy") is not True
                or not isinstance(node.get("id"), str) or not node["id"].strip()
                or type(metadata.get("node_count")) is not int or metadata["node_count"] != len(nodes)
                or type(version) is not int or version < 1 or status not in ("cold", "hit")):
            raise RuntimeError(f"unexpected {phase} topology node or metadata")
        sample[f"topology_{phase}_ms"] = round(elapsed * 1000, 3)
        sample[f"topology_{phase}_node_count"] = len(nodes)
        sample[f"topology_{phase}_graph_version"] = version
        sample[f"topology_{phase}_cache_status"] = status
    return sample


def measure(args, binary, folder, password, reopen):
    command = [
        binary, "server", "--http-bind", "127.0.0.1:0", "--log-format", "json",
        "--no-log-file", "--path", folder / "data.rdb", "--require-auth", "--vault",
        "--bootstrap-preset", "production",
    ]
    env = {
        "PATH": os.defpath, "HOME": str(folder), "TMPDIR": str(folder),
        "REDDB_CONFIG_FILE": str(folder / "config.json"), "RED_BACKUP_ON_SHUTDOWN": "0",
    }
    if os.name == "nt":
        env.update(SystemRoot=os.environ["SystemRoot"], USERPROFILE=str(folder),
                   TEMP=str(folder), TMP=str(folder))
    if args.startup_policy:
        command.extend(["--startup-policy", args.startup_policy])
    if reopen:
        command.append("--no-create-if-missing")
        env["REDDB_CERTIFICATE_FILE"] = str(folder / "certificate")
    else:
        command.extend(["--bootstrap-admin", "benchmark", "--bootstrap-admin-password-file",
                        folder / "password", "--bootstrap-cert-out", folder / "certificate"])
    log = folder / "server.log"
    with log.open("wb") as output:
        started = time.perf_counter()
        server = subprocess.Popen(command, cwd=folder, env=env, stdin=subprocess.DEVNULL,
                                  stdout=output, stderr=subprocess.STDOUT,
                                  creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            port = wait_for_listener(server, log)
            request(port, "/health/ready")
            ready = time.perf_counter()
            login = request(port, "/auth/login", {"username": "benchmark", "password": password})
            token = login.get("token")
            if not token:
                raise RuntimeError("login did not return a session token")
            if args.reopen and not reopen:
                if not request(port, "/admin/shutdown", {}, token).get("ok"):
                    raise RuntimeError("failed to shut down the disposable database")
                return
            logged_in = time.perf_counter()
            authenticated_query(port, token)
            completed = time.perf_counter()
            sample = {
                "scenario": "reopen" if reopen else "fresh",
                "startup_policy": args.startup_policy or "default",
                "ready_ms": round((ready - started) * 1000, 3),
                "login_ms": round((logged_in - ready) * 1000, 3),
                "first_query_ms": round((completed - logged_in) * 1000, 3),
                "authenticated_select_ms": round((completed - started) * 1000, 3),
                **idle_resources(server, args.idle_seconds),
                **query_sample(port, token, args.queries),
            }
            if args.topology_graph:
                sample.update(topology_sample(port, token))
            return sample
        finally:
            server.terminate()
            try:
                server.wait(timeout=30)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
                raise


def run_once(args, binary):
    with tempfile.TemporaryDirectory(prefix="reddb-startup-") as directory:
        folder = Path(directory).resolve()
        password = secrets.token_urlsafe(32)
        (folder / "password").write_text(password)
        (folder / "password").chmod(0o600)
        if args.reopen:
            measure(args, binary, folder, password, False)
        return measure(args, binary, folder, password, args.reopen)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Measure a disposable standalone HTTP server on Linux or Windows (psutil). "
                    "Each JSON line reports "
                    "elapsed time from process launch to readiness and the first authenticated "
                    "SELECT, process RSS high-water mark, and idle resource usage."
    )
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--label", type=str.strip, help="name for the first binary in JSON output")
    parser.add_argument("--compare-binary", type=Path,
                        help="alternate AB/BA pairs with this second binary (requires both labels)")
    parser.add_argument("--compare-label", type=str.strip, help="name for the second binary")
    parser.add_argument("--runs", type=int, default=3, help="measured runs per binary (default 3)")
    parser.add_argument("--warmup", type=int,
                        help="discard N runs per binary (default 1 for pairs, 0 otherwise)")
    parser.add_argument("--idle-seconds", type=float, default=1)
    parser.add_argument("--queries", type=int, default=0,
                        help="after idle sampling, time N sequential authenticated queries "
                             "with one HTTP connection per query (default 0)")
    parser.add_argument("--startup-policy", choices=["adaptive", "eager", "lazy"],
                        help="omit to benchmark the binary's default, including older builds")
    parser.add_argument("--reopen", action="store_true",
                        help="bootstrap and stop a disposable database before each timed launch")
    parser.add_argument("--topology-graph", action="store_true",
                        help="time two authenticated topology graph reads after idle and queries")
    args = parser.parse_args(argv)
    if args.runs < 1 or not math.isfinite(args.idle_seconds) or args.idle_seconds <= 0:
        parser.error("--runs and --idle-seconds must be positive")
    if args.queries < 0:
        parser.error("--queries must be nonnegative")
    if args.warmup is None:
        args.warmup = 1 if args.compare_binary else 0
    if args.warmup < 0:
        parser.error("--warmup must be nonnegative")
    if args.compare_binary:
        if not args.label or not args.compare_label or args.label == args.compare_label:
            parser.error("--compare-binary requires distinct, nonempty --label and --compare-label")
    elif args.compare_label is not None or args.label == "":
        parser.error("use a nonempty --label and provide --compare-label only with --compare-binary")
    if os.name == "nt" and psutil is None:
        parser.error("on Windows install psutil in the Python environment running this script")
    if os.name != "nt" and not Path("/proc/self/stat").is_file():
        parser.error("requires Linux procfs or Windows with psutil")
    binaries = [(args.label, args.binary.resolve(strict=True))]
    if args.compare_binary:
        binaries.append((args.compare_label, args.compare_binary.resolve(strict=True)))
    for run in range(1 - args.warmup, args.runs + 1):
        order = binaries if run % 2 else binaries[::-1]
        for position, (label, binary) in enumerate(order, 1):
            sample = run_once(args, binary)
            if run <= 0:
                continue
            row = {"run": run}
            if label:
                row["label"] = label
            if args.compare_binary:
                row["position"] = position
            print(json.dumps({**row, **sample}), flush=True)


if __name__ == "__main__":
    main()
