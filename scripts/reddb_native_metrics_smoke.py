"""Exercise the native RedDB metrics contract on an isolated loopback instance."""

import argparse
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack, closing


def loopback_ports(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]


def request(port, path, *, payload=None, token=None, expected=200):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        connection.request("POST" if payload is not None else "GET", path,
                           None if payload is None else json.dumps(payload), headers)
        response = connection.getresponse()
        body = response.read().decode()
    if response.status != expected:
        raise AssertionError(f"{path}: expected HTTP {expected}, got {response.status}")
    return body


def reject_incomplete_body(port):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as connection:
        connection.sendall(b"POST /query HTTP/1.1\r\nHost: localhost\r\n"
                           b"Content-Length: 8\r\nConnection: close\r\n\r\n{}")
        connection.shutdown(socket.SHUT_WR)
        with closing(http.client.HTTPResponse(connection)) as response:
            response.begin()
            assert response.status == 413


def sample(body, name, *, missing=None, **labels):
    values = []
    for line in body.splitlines():
        metric, _, value = line.partition(" ")
        if metric.split("{", 1)[0] == name and all(
            f'{key}="{label}"' in metric for key, label in labels.items()
        ):
            values.append(float(value))
    if not values and missing is not None:
        return missing
    if len(values) != 1:
        raise AssertionError(f"Expected one sample for {name} {labels}, got {values}")
    return values[0]


def wait_for_sample(scrape, name, expected, **labels):
    for _ in range(40):
        if sample(scrape(), name, **labels) == expected:
            return
        time.sleep(0.05)
    raise AssertionError(f"{name} {labels} did not reach {expected}")


def check_connections(scrape, http_port):
    gauge = "reddb_connections_active"
    accepted = "reddb_connections_accepted_total"
    before_http = sample(scrape(), accepted, transport="http")
    with ExitStack() as stack:
        for _ in range(3):
            stack.enter_context(socket.create_connection(("127.0.0.1", http_port), timeout=3))
        # The request that produces the scrape itself owns one more connection.
        wait_for_sample(scrape, gauge, 4, transport="http")
        held = scrape()
        assert sample(held, accepted, transport="http") >= before_http + 4
        assert sample(held, "http_active_handler_threads", transport="http") == 1
    wait_for_sample(scrape, gauge, 1, transport="http")


def check_wire_admission(scrape, port, transport):
    gauge = "reddb_connections_active"
    accepted = "reddb_connections_accepted_total"
    rejected = "reddb_connections_rejected_total"
    before = scrape()
    with socket.create_connection(("127.0.0.1", port), timeout=3):
        wait_for_sample(scrape, gauge, 1, transport=transport)
        with socket.create_connection(("127.0.0.1", port), timeout=3):
            wait_for_sample(scrape, rejected, sample(before, rejected, transport=transport) + 1,
                            transport=transport)
        held = scrape()
        assert sample(held, accepted, transport=transport) == (
            sample(before, accepted, transport=transport) + 2
        )
        assert sample(held, gauge, transport=transport) == 1
    wait_for_sample(scrape, gauge, 0, transport=transport)


def check_grpc(scrape, port):
    gauge = "reddb_connections_active"
    accepted = "reddb_connections_accepted_total"
    before = sample(scrape(), accepted, transport="grpc")
    with socket.create_connection(("127.0.0.1", port), timeout=3) as connection:
        # HTTP/2 connection preface and an empty SETTINGS frame. The
        # shared-port router uses the same preface to classify gRPC.
        connection.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + bytes((0, 0, 0, 4, 0, 0, 0, 0, 0)))
        wait_for_sample(scrape, gauge, 1, transport="grpc")
        assert sample(scrape(), accepted, transport="grpc") == before + 1
    wait_for_sample(scrape, gauge, 0, transport="grpc")
    assert 'reddb_connections_rejected_total{transport="grpc"}' not in scrape()


def exercise(port, pg_port, wire_port, grpc_port, password, patched, shared):
    def post(path, payload, token=None, expected=200):
        return request(port, path, payload=payload, token=token, expected=expected)

    admin = json.loads(post("/auth/login", {"username": "metrics_admin", "password": password}))["token"]
    post("/auth/users", {"username": "metrics_reader", "password": secrets.token_urlsafe(24),
                         "role": "read"}, admin, expected=201)
    policy = {"id": "smoke_metrics_read", "version": 1, "statements": [
        {"effect": "allow", "actions": ["ops:read:cluster"], "resources": ["ops:metrics"]}
    ]}
    post("/query", {"query": f"CREATE POLICY 'smoke_metrics_read' AS '{json.dumps(policy)}'"}, admin)
    post("/query", {"query": "ATTACH POLICY 'smoke_metrics_read' TO USER metrics_reader"}, admin)
    observer = json.loads(post("/auth/api-keys", {"username": "metrics_reader", "name": "smoke",
                                                  "role": "read"}, admin, expected=201))["key"]
    for path in ("/metrics", "/v1/ops/metrics"):
        request(port, path, expected=401)
        request(port, path, token=observer, expected=401)
        request(port, path, token=admin)

    def scrape():
        return request(port, "/metrics", token=admin)

    if patched:
        if not shared:
            check_connections(scrape, port)
            check_wire_admission(scrape, pg_port, "pgwire")
            check_wire_admission(scrape, wire_port, "redwire")
        check_grpc(scrape, grpc_port)
        assert 'reddb_connections_rejected_total{transport="http"}' not in scrape()
    before = scrape()
    post("/query", {"query": "SELECT 1 AS native_metrics_private_marker"}, admin)
    post("/query", {"query": "SELECT id FROM native_metrics_missing_fixture"}, admin, expected=404)
    request(port, "/native_metrics_private_path", token=admin, expected=404)
    reject_incomplete_body(port)
    after = scrape()

    assert sample(after, "reddb_health_status") == 2
    assert sample(after, "reddb_uptime_seconds") >= sample(before, "reddb_uptime_seconds")
    for status in ("2xx", "4xx"):
        series = {"method": "POST", "route": "/query", "status": status}
        assert sample(after, "reddb_http_requests_total", **series) == sample(
            before, "reddb_http_requests_total", missing=0, **series) + 1
    assert sample(after, "reddb_query_duration_seconds_count", kind="select") == 1
    assert sample(after, "reddb_query_duration_seconds_bucket", kind="select", le="+Inf") == 1
    assert sample(after, "reddb_query_duration_seconds_count", kind="internal") == sample(
        before, "reddb_query_duration_seconds_count", kind="internal") + 1
    assert sample(after, "http_handler_duration_seconds_count", transport="http") > sample(
        before, "http_handler_duration_seconds_count", transport="http")
    if patched:
        assert sample(after, "reddb_query_failures_total") == sample(before, "reddb_query_failures_total") + 1
        assert sample(after, "reddb_http_edge_responses_total", transport="http", status="4xx") == sample(
            before, "reddb_http_edge_responses_total", transport="http", status="4xx") + 3
    for private_value in ("native_metrics_private_marker", "native_metrics_missing_fixture",
                          "native_metrics_private_path", admin, observer):
        assert private_value not in after
    return after


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("red", type=Path)
    parser.add_argument("--expect-ingress", action="store_true",
                        help="require the local P0 patch's additional series")
    parser.add_argument("--save-scrape", type=Path)
    parser.add_argument("--shared-port", action="store_true")
    args = parser.parse_args()
    red = args.red.resolve()
    print(subprocess.check_output([red, "--version"], text=True).strip(), flush=True)
    with tempfile.TemporaryDirectory(prefix="reddb-metrics-smoke-") as directory:
        state = Path(directory)
        password = secrets.token_urlsafe(24)
        (state / "admin").write_text(password, encoding="utf-8")
        (state / "vault").write_text(secrets.token_urlsafe(24), encoding="utf-8")
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("RED_", "REDDB_"))}
        env["REDDB_VAULT_PASSPHRASE_FILE"] = str(state / "vault")
        env["REDDB_WIRE_MAX_CONNECTIONS"] = "1"
        port, pg_port, wire_port, grpc_port = loopback_ports(4)
        if args.shared_port:
            addresses = ["--bind", f"127.0.0.1:{port}"]
            grpc_port = port
        else:
            addresses = ["--http-bind", f"127.0.0.1:{port}", "--pg-bind", f"127.0.0.1:{pg_port}",
                         "--wire-bind", f"127.0.0.1:{wire_port}", "--grpc-bind", f"127.0.0.1:{grpc_port}"]
        with (state / "server.log").open("w", encoding="utf-8") as log:
            process = subprocess.Popen(
                [red, "server", *addresses, "--path", str(state / "db.rdb"),
                 "--require-auth", "--vault", "--bootstrap-preset", "production",
                 "--bootstrap-admin", "metrics_admin", "--bootstrap-admin-password-file",
                 str(state / "admin")], env=env, stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                deadline = time.monotonic() + 40
                while time.monotonic() < deadline and process.poll() is None:
                    try:
                        request(port, "/health/ready")
                        break
                    except (OSError, AssertionError):
                        time.sleep(0.15)
                else:
                    raise RuntimeError("RedDB did not become ready.")
                scrape = exercise(port, pg_port, wire_port, grpc_port, password,
                                  args.expect_ingress, args.shared_port)
                if args.save_scrape:
                    args.save_scrape.write_text(scrape, encoding="utf-8")
            finally:
                process.terminate()
                process.wait(timeout=10)
    checks = "PASS: authenticated scrape, request and SQL load, bounded labels"
    if args.expect_ingress:
        checks += ", gRPC connection lifecycle"
        if not args.shared_port:
            checks += ", idle HTTP and PostgreSQL/RedWire admission"
    print(checks)


if __name__ == "__main__":
    main()
