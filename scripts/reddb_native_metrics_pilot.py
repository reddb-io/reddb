"""Run a private RedDB and Prometheus dashboard pilot on Docker Desktop."""

import argparse
from contextlib import closing
from http.client import HTTPException
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

from reddb_native_metrics_smoke import loopback_ports, request


PROMETHEUS = "prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06"
SCRAPE_CONFIG = Path(__file__).resolve().parents[1] / "testdata/compose/reddb-native-metrics.prometheus.yml"


def wait_for(check, process, label):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline and process.poll() is None:
        try:
            if check():
                return
        except (AssertionError, OSError):
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{label} did not become ready.")


def prom_ready(port):
    with urlopen(f"http://127.0.0.1:{port}/api/v1/query?query=up", timeout=2) as response:
        return any(row["value"][1] == "1" for row in json.load(response)["data"]["result"])


def run(args, state):
    http_port, grpc_port = loopback_ports(2)
    password = secrets.token_urlsafe(24)
    (state / "admin").write_text(password, encoding="utf-8")
    (state / "vault").write_text(secrets.token_urlsafe(24), encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if not key.startswith(("RED_", "REDDB_"))}
    env["REDDB_VAULT_PASSPHRASE_FILE"] = str(state / "vault")
    docker_name = "reddb-native-pilot-" + secrets.token_hex(4)
    with (state / "red.log").open("w", encoding="utf-8") as log:
        server = subprocess.Popen(
            [args.red.resolve(), "server", "--http-bind", f"127.0.0.1:{http_port}",
             "--grpc-bind", f"127.0.0.1:{grpc_port}", "--path", str(state / "demo.rdb"),
             "--require-auth", "--vault", "--bootstrap-preset", "production",
             "--bootstrap-admin", "pilot_admin", "--bootstrap-admin-password-file", str(state / "admin")],
            stdout=log, stderr=subprocess.STDOUT, env=env,
        )
        prometheus = False
        try:
            wait_for(lambda: request(http_port, "/health/ready"), server, "RedDB")
            token = json.loads(request(http_port, "/auth/login", payload={
                "username": "pilot_admin", "password": password,
            }))["token"]
            settings = state / "prometheus"
            settings.mkdir()
            (settings / "token").write_text(token, encoding="utf-8")
            config = SCRAPE_CONFIG.read_text(encoding="utf-8")
            config = config.replace("reddb-monitoring.internal:5000", f"host.docker.internal:{http_port}")
            config = config.replace("/run/secrets/reddb-metrics-token", "/pilot/token")
            config = config.replace("instance: reddb-test-01", "instance: reddb-pilot").replace("15s", "5s")
            config_file = settings / "prometheus.yml"
            config_file.write_text(config, encoding="utf-8")
            mount = f"type=bind,source={settings},target=/pilot,readonly"
            subprocess.run(
                ["docker", "run", "--rm", "--mount", mount, "--entrypoint", "/bin/promtool",
                 PROMETHEUS, "check", "config", "/pilot/prometheus.yml"],
                check=True,
            )
            subprocess.run(
                ["docker", "run", "-d", "--rm", "--name", docker_name, "--mount", mount,
                 "-p", f"127.0.0.1:{args.port}:9090", PROMETHEUS, "--config.file=/pilot/prometheus.yml"],
                check=True, stdout=subprocess.DEVNULL,
            )
            prometheus = True
            wait_for(lambda: prom_ready(args.port), server, "Prometheus scrape")
            print(f"Prometheus em http://127.0.0.1:{args.port}/query", flush=True)
            while not (args.stop_file and args.stop_file.exists()):
                if server.poll() is not None:
                    raise RuntimeError(f"RedDB stopped with status {server.returncode}.")
                try:
                    with closing(socket.create_connection(("127.0.0.1", grpc_port), timeout=3)) as connection:
                        preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
                        connection.sendall(preface + bytes((0, 0, 0, 4, 0, 0, 0, 0, 0)))
                        for count in range(30):
                            if args.stop_file and args.stop_file.exists():
                                return
                            request(http_port, "/query", payload={"query": "SELECT 1"}, token=token)
                            if count % 5 == 0:
                                request(http_port, "/query",
                                        payload={"query": "SELECT id FROM pilot_missing_table"},
                                        token=token, expected=404)
                            time.sleep(0.6)
                except (OSError, HTTPException) as error:
                    # A failed synthetic request must leave Prometheus and its history up.
                    print(f"Tráfego de teste interrompido, tentando novamente ({error}).",
                          file=sys.stderr, flush=True)
                    time.sleep(1)
        finally:
            if prometheus:
                subprocess.run(["docker", "stop", docker_name], stdout=subprocess.DEVNULL, check=False)
            server.terminate()
            server.wait(timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("red", type=Path)
    parser.add_argument("--port", type=int, default=19090)
    parser.add_argument("--stop-file", type=Path,
                        help="exit cleanly when this file appears")
    args = parser.parse_args()
    if args.stop_file and args.stop_file.exists():
        parser.error("--stop-file already exists")
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, signal.default_int_handler)
    with tempfile.TemporaryDirectory(prefix="reddb-dashboard-pilot-") as directory:
        try:
            run(args, Path(directory))
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
