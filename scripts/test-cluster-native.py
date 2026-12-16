#!/usr/bin/env python3
"""Exercise RF=3 native SQL on three disposable members and reopen every file.

Run with --binary path/to/red. Only processes created by this test are killed.
"""
import argparse
from contextlib import ExitStack
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def seed(query):
    for ddl in ("KV receipts", "DOCUMENT pets", "GRAPH links",
                "VECTOR products DIM 4 METRIC cosine", "TIMESERIES latency",
                "HYPERTABLE orders TIME_COLUMN ts CHUNK_INTERVAL '1d'", "TIMESERIES samples"):
        query("CREATE " + ddl)
    query("INSERT INTO receipts KV (key,value) VALUES ('order-7','paid')")
    query("INSERT INTO orders (ts,order_id,cents) VALUES (1796601600000000000,7,723)")
    query("""INSERT INTO pets DOCUMENT VALUES ({"pet":1,"name":"Luna","visits":[1,2]})""")
    query("INSERT INTO products VECTOR (dense,content) VALUES ([2,2,2,2],'sku-1')")
    query("INSERT INTO links NODE (label,node_type,code) VALUES ('pet1','pet',1)")
    points = ",".join(
        f"""('request_ms',{20+i},{{"shop":"south"}},{1796601600000000000+i*600000000000})"""
        for i in range(12)
    )
    query("INSERT INTO latency (metric,value,tags,timestamp) VALUES " + points)


def verify(query, graph_size):
    cases = [
        ("receipts", "key,value", [("order-7", "paid")]),
        ("receipts", "value", [("paid",)]),
        ("orders", "order_id,cents", [(7, 723)]),
        ("pets", "pet,name", [(1, "Luna")]),
        ("products", "content", [("sku-1",)]),
        ("links", "label,code", [(f"pet{i}", i) for i in range(1, graph_size + 1)]),
        ("latency", "metric,value", [("request_ms", i) for i in range(20, 32)]),
        ("latency WHERE tags.shop = 'south'", "value", [(i,) for i in range(20, 32)]),
    ]
    for source, fields, expected in cases:
        counts = query("SELECT COUNT(*) FROM " + source)
        if len(counts) != 1 or list(counts[0].values()) != [len(expected)]:
            raise AssertionError((source, "count", counts, len(expected)))
        for projection in ("*", fields):
            sql = f"SELECT {projection} FROM {source}"
            rows = query(sql)
            actual = sorted(tuple(row[k] for k in fields.split(",")) for row in rows)
            if actual != expected:
                raise AssertionError((sql, actual, expected))
            if any("__reddb_shard_key" in row for row in rows):
                raise AssertionError(("internal key leaked", sql))
            if source == "orders" and projection == "*":
                if rows[0].get("ts") != {"$int": "1796601600000000000"}:
                    raise AssertionError(("order timestamp", rows))
            if source == "pets" and projection == "*":
                if rows[0].get("body") != {"pet": 1, "name": "Luna", "visits": [1, 2]}:
                    raise AssertionError(("document payload", rows))
                if rows[0].get("visits") != [1, 2]:
                    raise AssertionError(("document array", rows))
            if source.startswith("latency") and projection == "*":
                for row in rows:
                    ts = 1796601600000000000 + (int(row["value"]) - 20) * 600000000000
                    if (row.get("tags") != {"shop": "south"}
                            or row.get("timestamp") != {"$uint": str(ts)}):
                        raise AssertionError(("sample metadata", row))


def samples():
    for i in range(1000):
        yield f"metric_{i % 13}", i, {"host": f"host_{i % 7}"}, 1796601600000000000 + i * 1000000000


def verify_samples(query):
    counts = query("SELECT COUNT(*) FROM samples")
    if len(counts) != 1 or list(counts[0].values()) != [1000]:
        raise AssertionError(("samples count", counts))
    rows = query("SELECT metric,value,tags,timestamp FROM samples")
    if len(rows) != 1000:
        raise AssertionError(("samples cardinality", len(rows)))
    for row, (metric, value, tags, stamp) in zip(sorted(rows, key=lambda r: r["value"]), samples()):
        if (row["metric"], row["value"], row["tags"], row["timestamp"]) != (
                metric, value, tags, {"$uint": str(stamp)}):
            raise AssertionError(("unexpected sample", value, row))
    filtered = query("SELECT value FROM samples WHERE tags.host = 'host_5'")
    if sorted(row["value"] for row in filtered) != list(range(5, 1000, 7)):
        raise AssertionError(("host_5 membership", len(filtered)))


def request(port, path, sql=None):
    con = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        payload = json.dumps({"query": sql}) if sql else None
        con.request("POST" if sql else "GET", path, payload, {"Content-Type": "application/json"})
        response = con.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError((port, sql, response.status, body[:300]))
        if not sql:
            return json.loads(body)
        doc = json.loads(body)
        if not doc.get("ok", True) or doc.get("error"):
            raise RuntimeError((port, sql, doc))
        return [r["values"] for r in doc["result"]["records"]]
    finally:
        con.close()


def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=15)


def exercise(binary, root):
    with ExitStack() as sockets:
        ports = []
        for _ in range(9):
            listener = sockets.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            ports.append(listener.getsockname()[1])
    nodes = [ports[n:n+3] for n in range(0, 9, 3)]
    peers = ",".join(
        f"node-{i}=grpc=http://127.0.0.1:{g};http=http://127.0.0.1:{h};redwire=127.0.0.1:{w}"
        for i, (h, g, w) in enumerate(nodes, 1)
    )
    shared = secrets.token_hex(32)

    def start(stack, index, clustered):
        http, grpc, wire = nodes[index]
        env = {k: v for k, v in os.environ.items() if not k.startswith("REDDB_")}
        env.update(REDDB_AUTH="false", REDDB_REQUIRE_AUTH="false", REDDB_VAULT="false",
                   REDDB_BOOTSTRAP_PRESET="simple")
        role = "cluster-member" if clustered else "standalone"
        cmd = [binary, "server", "--role", role, "--no-auth", "--workers", "2",
               "--path", str(root / f"node-{index}.rdb"), "--grpc-bind", f"127.0.0.1:{grpc}",
               "--http-bind", f"127.0.0.1:{http}", "--wire-bind", f"127.0.0.1:{wire}"]
        if clustered:
            env.update(REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID="test-native",
                       REDDB_CLUSTER_REPLICATION_FACTOR="3", REDDB_CLUSTER_COMMIT_POLICY="quorum",
                       REDDB_CLUSTER_RANGES_PER_COLLECTION="12", REDDB_CLUSTER_PEERS=peers,
                       REDDB_NODE_ID=f"node-{index+1}", REDDB_CLUSTER_VOTERS="node-1,node-2,node-3",
                       REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c",
                       REDDB_CLUSTER_FAILOVER_MS="1250", REDDB_SUPERVISOR_HEARTBEAT_MS="120",
                       REDDB_SUPERVISOR_LEASE_WINDOW_MS="1100",
                       REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS="800",
                       REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS="1300",
                       REDDB_SUPERVISOR_SHARED_SECRET=shared)
        else:
            cmd.extend(["--storage-preset", "cluster"])
        process = subprocess.Popen(cmd, cwd=root, env=env)
        stack.callback(stop, process)
        return process

    def wait_ready(index, process, clustered=False):
        deadline = time.monotonic() + 60
        while process.poll() is None and time.monotonic() < deadline:
            try:
                request(nodes[index][0], "/health/ready")
                if clustered:
                    view = request(nodes[index][0], "/cluster/topology")
                    if not (view.get("admitted") and view.get("lease_valid")):
                        time.sleep(0.1)
                        continue
                return
            except (OSError, RuntimeError):
                time.sleep(0.1)
        raise RuntimeError(f"node {index+1} not ready, status {process.poll()}")

    def query(index):
        return lambda sql: request(nodes[index][0], "/query", sql)

    with ExitStack() as cluster:
        processes = [start(cluster, i, True) for i in range(3)]
        for i, process in enumerate(processes):
            wait_ready(i, process, clustered=True)
        seed(query(0))
        for i in range(3):
            verify(query(i), 1)
        query(0)("INSERT INTO links NODE (label,node_type,code) VALUES ('pet2','pet',2),('pet3','pet',3)")
        points = list(samples())
        for batch in range(10):
            values = ",".join(
                f"('{metric}',{value},{json.dumps(tags)},{stamp})"
                for metric, value, tags, stamp in points[batch * 100:(batch + 1) * 100]
            )
            query(batch % 3)("INSERT INTO samples (metric,value,tags,timestamp) VALUES " + values)
        for i in range(3):
            verify(query(i), 3)
            verify_samples(query(i))
            print(f"cluster endpoint {i+1} OK", flush=True)

    for i in range(3):
        with ExitStack() as standalone:
            wait_ready(i, start(standalone, i, False))
            verify(query(i), 3)
            verify_samples(query(i))
            entries = query(i)("SELECT * FROM red.timeseries.series")
            ids = [row["series_id"] for row in entries if row["collection"] == "samples"]
            if len(ids) != 91 or len(set(ids)) != 91:
                raise AssertionError(("invalid local series dictionary", i + 1, len(ids), len(set(ids))))
            print(f"reopened file {i+1} OK", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    with tempfile.TemporaryDirectory(prefix="reddb-native-") as temp:
        exercise(str(parser.parse_args().binary.resolve(strict=True)), Path(temp))
