import argparse
from contextlib import contextmanager
from decimal import Decimal
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from reddb_native_metrics_pilot import wait_for
from reddb_native_metrics_smoke import loopback_ports, request


CONFIG = Path(__file__).resolve().parents[1] / "examples/otlp-metrics/collector.yaml"


@contextmanager
def running(command, env, state):
    process = subprocess.Popen(command, env=env, cwd=state)
    try:
        yield process
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def metrics(now):
    start = str(now - 5_000_000_000)
    point = {
        "timeUnixNano": str(now),
        "attributes": [{"key": "host", "value": {"stringValue": "edge-1"}}],
    }
    gauge = {"name": "checkout_depth", "gauge": {"dataPoints": [dict(point, asDouble=7.25)]}}
    counter = {"name": "checkout_orders", "sum": {
        "aggregationTemporality": 2,
        "isMonotonic": True,
        "dataPoints": [dict(point, startTimeUnixNano=start, asInt="13")],
    }}
    histogram = {"name": "checkout_latency", "histogram": {
        "aggregationTemporality": 2,
        "dataPoints": [dict(point, startTimeUnixNano=start, count="5", sum=2.25,
                            bucketCounts=["2", "2", "1"], explicitBounds=[0.1, 0.5])],
    }}
    return {"resourceMetrics": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
        "scopeMetrics": [{"scope": {"name": "demo"}, "metrics": [gauge, counter, histogram]}],
    }]}


def check_series(http, admin, process, name, expected, expected_ms):
    path = f"/api/v1/query?query={name}"

    def read():
        return json.loads(request(http, path, token=admin), parse_float=Decimal)["data"]["result"]

    wait_for(read, process, name)
    rows = read()
    for row in rows:
        timestamp = row["value"][0]
        if not isinstance(timestamp, (int, Decimal)) or timestamp * 1000 != expected_ms:
            raise AssertionError(f"Unexpected {name} timestamp {timestamp}, expected {expected_ms} ms")
        if row["metric"]["host"] != "edge-1" or row["metric"]["job"] != "checkout":
            raise AssertionError(f"Unexpected {name} labels: {row['metric']}")
    values = {row["metric"].get("le"): float(row["value"][1]) for row in rows}
    if len(rows) != len(expected) or values != expected:
        raise AssertionError(f"Unexpected {name} samples: {values}")
    print(name, values if len(values) > 1 else values[None])


def round_trip(http, receiver, collector, env, state, admin):
    def post(path, payload, expected=200):
        return request(http, path, payload=payload, token=admin, expected=expected)

    post("/query", {"query": "CREATE METRICS telemetry"})
    user = "otel_writer"
    post("/auth/users", {"username": user, "password": secrets.token_urlsafe(24),
                         "role": "write"}, 201)
    policy = {"id": "push_samples", "version": 1, "statements": [
        {"effect": "allow", "actions": ["insert"], "resources": ["metrics:telemetry"]}
    ]}
    post("/query", {"query": f"CREATE POLICY 'push_samples' AS '{json.dumps(policy)}'"})
    post("/query", {"query": f"ATTACH POLICY 'push_samples' TO USER {user}"})
    key = json.loads(post("/auth/api-keys", {"username": user, "name": "demo",
                                             "role": "write"}, 201))["key"]
    settings = dict(env, REDDB_HTTP_PORT=str(http), OTLP_PORT=str(receiver), REDDB_TOKEN=key)
    with running([collector, "--config", CONFIG], settings, state) as process:
        wait_for(lambda: request(receiver, "/v1/metrics", payload={}), process, "Collector")
        now = time.time_ns()
        result = json.loads(request(receiver, "/v1/metrics", payload=metrics(now)))
        if int(result.get("partialSuccess", {}).get("rejectedDataPoints", 0)):
            raise AssertionError("Collector rejected metric samples")
        expected_ms = now // 1_000_000
        for name, expected in [
            ("checkout_depth", {None: 7.25}),
            ("checkout_orders_total", {None: 13}),
            ("checkout_latency_sum", {None: 2.25}),
            ("checkout_latency_count", {None: 5}),
            ("checkout_latency_bucket", {"0.1": 2, "0.5": 4, "+Inf": 5}),
        ]:
            check_series(http, admin, process, name, expected, expected_ms)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("red", type=Path)
    parser.add_argument("collector", type=Path)
    args = parser.parse_args()
    http, receiver = loopback_ports(2)
    with tempfile.TemporaryDirectory(prefix="reddb-otlp-") as directory:
        state = Path(directory)
        password = secrets.token_urlsafe(24)
        (state / "admin").write_text(password, encoding="utf-8")
        (state / "vault").write_text(secrets.token_urlsafe(24), encoding="utf-8")
        keep = {"PATH", "SYSTEMROOT", "WINDIR", "TMP", "TEMP", "TMPDIR", "COMSPEC", "SYSTEMDRIVE"}
        env = {key: value for key, value in os.environ.items() if key.upper() in keep}
        env.update(HOME=str(state), USERPROFILE=str(state))
        server_env = dict(env, REDDB_VAULT_PASSPHRASE_FILE=str(state / "vault"))
        command = [args.red.resolve(), "server", "--bind", f"127.0.0.1:{http}",
                   "--path", str(state / "demo.rdb"), "--require-auth", "--vault",
                   "--bootstrap-preset", "production", "--bootstrap-admin", "metrics_admin",
                   "--bootstrap-admin-password-file", str(state / "admin")]
        with running(command, server_env, state) as server:
            wait_for(lambda: request(http, "/health/ready"), server, "RedDB")
            admin = json.loads(request(http, "/auth/login", payload={
                "username": "metrics_admin", "password": password,
            }))["token"]
            round_trip(http, receiver, args.collector.resolve(), env, state, admin)
    print("OTLP metric round trip passed")


if __name__ == "__main__":
    main()
