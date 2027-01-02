#!/usr/bin/env python3
import argparse
import http.client
import json
import math
import os
import platform
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from urllib.parse import urlsplit


class Invalid(RuntimeError):
    pass


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


def reason(exc):
    return str(exc) if isinstance(exc, Invalid) else type(exc).__name__


def unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def invalid_number(value):
    raise Invalid("non-finite JSON number")


def origin(value):
    try:
        parts = urlsplit(value)
        if (parts.scheme in ("http", "https") and parts.hostname and parts.port != 0
                and parts.username is None and parts.path in ("", "/")
                and not any(c in value for c in "?#\\") and not any(c.isspace() for c in value)):
            return f"{parts.scheme}://{parts.netloc.lower()}"
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected an HTTP(S) origin without credentials or path")


def options(argv):
    parser = argparse.ArgumentParser(
        description="Compare RedDB HTTP SQL ingress on private, disposable clusters. "
                    "Creates two unique tables and leaves them in place. Writes JSON to stdout.",
        epilog="Use --members http://m1:5000 http://m2:5000 --routers http://r1:5000 http://r2:5000 "
               "--workers 8 --warmup 100 --operations 1000 --rounds 4. "
               "Each phase must cover all workers and origins. Summary ops/s uses total measured time. "
               "Nearest-rank p50/p99 in microseconds include response validation. "
               "The final verification includes warmup rows and scans each table through every origin. "
               "Only valid-diagnostic with exit code 0 is usable. Verify backend launch roles separately.")
    parser.add_argument("--members", nargs="+", required=True, type=origin, help="symmetric member origins")
    parser.add_argument("--routers", nargs="+", required=True, type=origin, help="router origins serving data nodes")
    parser.add_argument("--workers", type=int, default=8, help="concurrent clients per arm")
    parser.add_argument("--operations", type=int, default=1000, help="inserts, then as many point reads per arm per round")
    parser.add_argument("--warmup", type=int, default=100, help="untimed inserts and reads per arm before each sample")
    parser.add_argument("--rounds", type=int, default=4, help="even number of paired rounds in alternating AB, BA order")
    parser.add_argument("--timeout", type=float, default=15, help="socket and catalog wait timeout in seconds")
    parser.add_argument("--token-env", help="name of environment variable containing the bearer token")
    args = parser.parse_args(argv)
    urls = args.members + args.routers
    if len(set(urls)) != len(urls):
        parser.error("all origins must be distinct")
    if args.rounds < 2 or args.rounds % 2 or args.workers < 1:
        parser.error("use an even number of rounds >= 2 and positive workers")
    if min(args.operations, args.warmup) < max(args.workers, len(args.members), len(args.routers)):
        parser.error("warmup and operations must each cover all workers and origins in each arm")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout must be finite and positive")
    headers = {"Content-Type": "application/json"}
    if args.token_env is not None:
        token = os.environ.get(args.token_env)
        if not token or not all(33 <= ord(c) <= 126 for c in token):
            parser.error("bearer token environment variable missing, empty or invalid")
        headers["Authorization"] = "Bearer " + token
    return args, headers


class Client:
    def __init__(self, url, headers, timeout, router):
        parts = urlsplit(url)
        connection = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        self.conn = connection(parts.hostname, parts.port, timeout=timeout)
        self.headers = headers
        self.router = router

    def close(self):
        self.conn.close()

    def request(self, path, sql=None):
        body = json.dumps({"query": sql}) if sql else None
        self.conn.request("POST" if sql else "GET", path, body, self.headers)
        with self.conn.getresponse() as response:
            raw = response.read()
        require(response.status == 200, f"HTTP {response.status}")
        reply = json.loads(raw, object_pairs_hook=unique_object, parse_constant=invalid_number)
        require(isinstance(reply, dict) and reply.get("ok", True) is True
                and "error" not in reply and "error_code" not in reply, "server error or malformed reply")
        return reply

    def query(self, sql):
        reply = self.request("/query", sql)
        result = reply.get("result")
        require(reply.get("ok") is True and isinstance(result, dict) and result.get("ok", True) is True
                and "error" not in result and "error_code" not in result
                and isinstance(result.get("records"), list), "invalid SQL envelope")
        rows = [record["values"] for record in result["records"]]
        require(all(isinstance(row, dict) for row in rows), "malformed row")
        affected = reply.get("affected_rows", 0)
        require(type(affected) is int and affected >= 0, "invalid affected_rows")
        if self.router:
            require(type(reply.get("affected")) is int and reply["affected"] == affected
                    and "affected_rows" in reply and reply.get("rows") == rows
                    and reply["columns"] == result["columns"], "inconsistent router result")
        else:
            require(type(reply.get("record_count")) is int and reply["record_count"] == len(rows),
                    "inconsistent member record count")
        if sql.startswith("INSERT"):
            statement = reply.get("statement" if self.router else "statement_type")
            require(statement == "insert" and affected == 1 and not rows, "insert did not acknowledge exactly one row")
        elif sql.startswith("SELECT"):
            require(affected == 0 and result["columns"] == ["id", "payload"], "unexpected read result")
            if self.router:
                require(all(type(row.get("id")) is int for row in reply["rows"]), "invalid router ID")
        return rows


def topology(clients):
    clusters, nodes = set(), []
    for client in clients:
        view = client.request("/cluster/topology")
        cluster = view["cluster_id"]
        require(isinstance(cluster, str) and cluster and cluster != "standalone", "expected cluster")
        peers = tuple(sorted(p["node_id"] for p in view["peers"] if p["is_witness"] is False))
        require(peers and all(isinstance(p, str) and p for p in peers), "no valid data peers")
        clusters.add((cluster, peers))
        if client.router:
            ready = client.request("/health/ready")
            require(view.get("role") == "router" and view.get("ok") is True
                    and ready.get("ok") is True and ready.get("role") == "router" and ready.get("stateless") is True
                    and ready.get("ready") is True, "expected a ready stateless router")
            node = ready["node_id"]
        else:
            node = view["node_id"]
            require(view.get("role", "cluster-member") == "cluster-member" and node in peers,
                    "expected a symmetric cluster member")
        require(isinstance(node, str) and node and node not in nodes, "missing or duplicate ingress node ID")
        nodes.append(node)
    require(len(clusters) == 1, "inconsistent cluster ID or peer inventory within arm")
    cluster, peers = clusters.pop()
    return {"cluster_id": cluster, "data_peers": peers, "nodes": nodes}


def prepare(clients, table, timeout):
    clients[0].query(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)")
    deadline = time.monotonic() + timeout
    for client in clients:
        while True:
            view = client.request(f"/cluster/topology?collection={table}")
            if any(span["collection"] == table for span in view["ranges"]):
                break
            require(time.monotonic() < deadline, "fixture absent from ingress catalog")
            time.sleep(0.1)


def payload(key):
    return f"ingress-{key:012d}"


def check_row(row, key):
    require(type(row.get("id")) is int and row["id"] == key and row.get("payload") == payload(key),
            f"wrong ID or payload for {key}")


def metrics(latencies, seconds):
    ordered = sorted(latencies)
    return {"operations": len(ordered), "seconds": seconds, "ops_s": len(ordered) / seconds,
            "p50_us": ordered[math.ceil(len(ordered) * .50) - 1] / 1000,
            "p99_us": ordered[math.ceil(len(ordered) * .99) - 1] / 1000}


def phase(pool, lanes, table, first, count, operation, acknowledged, failures):
    gate = threading.Barrier(len(lanes), timeout=30)
    stopped = threading.Event()

    def worker(index):
        clients = lanes[index]
        completed = []
        gate.wait()
        start = time.perf_counter_ns()
        for offset in range(index, count, len(lanes)):
            if stopped.is_set():
                break
            key = first + offset
            endpoint = (offset + int(operation == "select")) % len(clients)
            sql = (f"INSERT INTO {table} (id,payload) VALUES ({key},'{payload(key)}')" if operation == "insert"
                   else f"SELECT id,payload FROM {table} WHERE id = {key}")
            try:
                begin = time.perf_counter_ns()
                rows = clients[endpoint].query(sql)
                if operation == "select":
                    require(len(rows) == 1, "expected one point-read result")
                    check_row(rows[0], key)
                completed.append((key, time.perf_counter_ns() - begin))
            except Exception as exc:
                stopped.set()
                failures.append({"table": table, "operation": operation, "id": key,
                                 "endpoint": endpoint, "error": reason(exc)})
                break
        return start, time.perf_counter_ns(), completed

    batches = list(pool.map(worker, range(len(lanes))))
    elapsed = (max(end for _, end, _ in batches) - min(start for start, _, _ in batches)) / 1e9
    samples = [item for _, _, batch in batches for item in batch]
    if operation == "insert":
        acknowledged.update(key for key, _ in samples)
    return [duration for _, duration in samples], elapsed


def audit(client, table, acknowledged):
    rows = client.query(f"SELECT id,payload FROM {table}")
    seen = set()
    for row in rows:
        key = row["id"]
        require(type(key) is int and key in acknowledged and key not in seen, "unexpected or duplicate ID")
        check_row(row, key)
        seen.add(key)
    require(seen == acknowledged, f"missing {len(acknowledged - seen)} acknowledged IDs")
    return len(seen)


def benchmark(args, headers):
    arms = ("members", "routers")
    run_id = uuid.uuid4().hex
    tables = {arm: f"ingress_{run_id}_{arm[0]}" for arm in arms}
    failures = []
    report = {"schema": "reddb.sql-ingress.v1", "status": "invalid", "config": vars(args),
              "python": platform.python_version(), "tables": tables, "topology": {},
              "samples": [], "failures": failures, "verification": {}}
    acknowledged = {arm: set() for arm in arms}
    prepared = []
    operations = ("insert", "select")
    pooled = {arm: {op: [] for op in operations} for arm in arms}

    def connections(stack, arm):
        return [stack.enter_context(closing(Client(url, headers, args.timeout, arm == "routers")))
                for url in getattr(args, arm)]

    try:
        for arm in arms:
            with ExitStack() as stack:
                report["topology"][arm] = topology(connections(stack, arm))
        require(report["topology"]["members"]["cluster_id"] != report["topology"]["routers"]["cluster_id"],
                "use separate clusters with distinct REDDB_CLUSTER_ID values")
        for arm in arms:
            with ExitStack() as stack:
                prepare(connections(stack, arm), tables[arm], args.timeout)
                prepared.append(arm)
        for index in range(args.rounds):
            for arm in arms if index % 2 == 0 else reversed(arms):
                first = 1 + index * (args.warmup + args.operations)
                sample = {"round": index + 1, "arm": arm, "first_measured_id": first + args.warmup}
                report["samples"].append(sample)
                with ExitStack() as stack, ThreadPoolExecutor(args.workers) as pool:
                    lanes = [connections(stack, arm) for _ in range(args.workers)]
                    for label, count in (("warmup", args.warmup), ("measured", args.operations)):
                        sample[label] = {}
                        for op in operations:
                            times, elapsed = phase(pool, lanes, tables[arm], first, count, op,
                                                   acknowledged[arm], failures)
                            sample[label][op] = {"completed": len(times)}
                            if failures:
                                return report
                            require(len(times) == count, "incomplete phase")
                            if label == "measured":
                                sample[label][op] = metrics(times, elapsed)
                                pooled[arm][op].extend(times)
                        first += count
    except Exception as exc:
        failures.append({"arm": arm, "error": reason(exc)})
    finally:
        for arm in prepared:
            checks = {"acknowledged": len(acknowledged[arm]), "verified_by_endpoint": []}
            report["verification"][arm] = checks
            for index, url in enumerate(getattr(args, arm)):
                try:
                    with closing(Client(url, headers, args.timeout, arm == "routers")) as client:
                        checks["verified_by_endpoint"].append(audit(client, tables[arm], acknowledged[arm]))
                except Exception as exc:
                    failures.append({"arm": arm, "operation": "audit", "endpoint": index, "error": reason(exc)})
    if failures:
        return report
    report["summary"] = {}
    for arm in arms:
        report["summary"][arm] = {}
        for op in operations:
            seconds = sum(s["measured"][op]["seconds"] for s in report["samples"] if s["arm"] == arm)
            report["summary"][arm][op] = metrics(pooled[arm][op], seconds)
    report["status"] = "valid-diagnostic"
    return report


def main(argv=None):
    report = benchmark(*options(argv))
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0 if report["status"] == "valid-diagnostic" else 1


if __name__ == "__main__":
    sys.exit(main())
