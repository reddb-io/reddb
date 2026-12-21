#!/usr/bin/env python3
"""Boot real `red` processes with the release image ENV plus rendered chart env.

`helm template` output alone cannot show what a pod inherits from the image. This
test reads the ENV instructions of docker/Dockerfile.release, applies each
container's rendered `env` and `args` on top as Kubernetes does, and starts the
binary. Only addresses and the data directory are rewritten for localhost.

Requires helm and PyYAML:
    python3 scripts/test-helm-release-boot.py --binary target/debug/red --rounds 5
"""

import argparse
import base64
import http.client
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
CHART = ROOT / "charts" / "reddb"
NAMESPACE = "reddb-test"
CONTAINER_PORTS = (5000, 5050, 55055)
CLUSTER = ["-f", str(CHART / "ci" / "cluster-values.yaml")]
CREDENTIALS = {"REDDB_USERNAME": "admin", "REDDB_PASSWORD": "boot-test-password",
               "REDDB_VAULT_PASSPHRASE": "boot-test-passphrase"}


def image_env():
    env = {}
    for line in (ROOT / "docker" / "Dockerfile.release").read_text(encoding="utf-8").splitlines():
        if line.startswith("ENV "):
            env.update(pair.split("=", 1) for pair in shlex.split(line[4:]))
    # The test is meaningless if the image stops carrying its secure defaults.
    assert env["REDDB_BOOTSTRAP_PRESET"] == "production" and env["REDDB_REQUIRE_AUTH"] == "true"
    return env


def render(*args):
    output = subprocess.run(
        [shutil.which("helm"), "template", "smoke", str(CHART), "--namespace", NAMESPACE, *args],
        check=True, capture_output=True, encoding="utf-8").stdout
    return [doc for doc in yaml.safe_load_all(output) if doc]


def extra_env(values):
    args = []
    for index, (name, value) in enumerate(values.items()):
        args += ["--set-string", f"config.extraEnv[{index}].name={name}",
                 "--set-string", f"config.extraEnv[{index}].value={value}"]
    return args


def container_env(docs, container, pod):
    """Image ENV, then container env in order. Later duplicates win, as in a pod."""
    secrets = {}
    for doc in docs:
        if doc["kind"] == "Secret":
            data = {k: base64.b64decode(v).decode() for k, v in (doc.get("data") or {}).items()}
            secrets[doc["metadata"]["name"]] = {**data, **(doc.get("stringData") or {})}
    env = image_env()
    for entry in container["env"]:
        source = entry.get("valueFrom") or {}
        if "secretKeyRef" in source:
            ref = source["secretKeyRef"]
            value = secrets[ref["name"]][ref["key"]]
        elif "fieldRef" in source:
            value = {"metadata.name": pod,
                     "metadata.namespace": NAMESPACE}[source["fieldRef"]["fieldPath"]]
        else:
            value = re.sub(r"\$\((\w+)\)", lambda m: env.get(m[1], m[0]), entry.get("value") or "")
        env[entry["name"]] = value
    return env


class Release:
    """One rendered release whose pods run as local processes."""

    def __init__(self, stack, root, *args):
        self.stack, self.root, self.docs = stack, root, render(*args)
        self.pods, self.ports = {}, {}
        for doc in self.docs:
            if doc["kind"] in ("StatefulSet", "Deployment"):
                container = doc["spec"]["template"]["spec"]["containers"][0]
                for index in range(doc["spec"].get("replicas", 1)):
                    self.pods[f"{doc['metadata']['name']}-{index}"] = container
        with ExitStack() as sockets:
            for pod in self.pods:
                self.ports[pod] = {}
                for port in CONTAINER_PORTS:
                    listener = sockets.enter_context(socket.socket())
                    listener.bind(("127.0.0.1", 0))
                    self.ports[pod][port] = listener.getsockname()[1]

    def localize(self, value, pod):
        value = re.sub(r"([\w-]+)\.[\w.-]+\.svc\.cluster\.local:(\d+)",
                       lambda m: f"127.0.0.1:{self.ports[m[1]][int(m[2])]}", value)
        value = re.sub(r"0\.0\.0\.0:(\d+)",
                       lambda m: f"127.0.0.1:{self.ports[pod][int(m[1])]}", value)
        return re.sub(r"^/data\b", lambda _: (self.root / pod).as_posix(), value)

    def start(self, pod):
        container = self.pods[pod]
        (self.root / pod).mkdir(exist_ok=True)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
        env.update((k, self.localize(v, pod))
                   for k, v in container_env(self.docs, container, pod).items())
        log = self.stack.enter_context(open(self.root / f"{pod}.log", "wb"))
        process = subprocess.Popen(
            [BINARY, *(self.localize(str(a), pod) for a in container["args"])],
            cwd=self.root / pod, env=env, stdout=log, stderr=subprocess.STDOUT)
        self.stack.callback(lambda: (process.kill(), process.wait(timeout=15)))
        return process

    def log(self, pod):
        return (self.root / f"{pod}.log").read_text(encoding="utf-8", errors="replace")

    def request(self, pod, path, sql=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.ports[pod][5000], timeout=15)
        try:
            body = json.dumps({"query": sql}) if sql else None
            connection.request("POST" if sql else "GET", path, body,
                               {"Content-Type": "application/json"})
            response = connection.getresponse()
            return response.status, response.read().decode("utf-8", "replace")
        finally:
            connection.close()

    def wait_ready(self, pod, process, timeout=90):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError(f"{pod} exited {process.returncode}:\n{self.log(pod)[-2000:]}")
            try:
                last = self.request(pod, "/health/ready")
                if last[0] == 200:
                    return
            except OSError as error:
                last = error
            time.sleep(0.1)
        raise AssertionError(f"{pod} not ready ({last}):\n{self.log(pod)[-2000:]}")

    def query(self, pod, sql):
        status, body = self.request(pod, "/query", sql)
        assert status == 200, f"{pod}: {sql}: {status} {body[:500]}"
        document = json.loads(body)
        assert document.get("ok", True) and not document.get("error"), f"{pod}: {sql}: {body[:500]}"
        # Routers return `rows`, members return `result.records`, DDL neither.
        if "rows" in document:
            return document["rows"]
        return [r["values"] for r in document.get("result", {}).get("records", [])]


def release(root, name, *args):
    stack = ExitStack()
    (root / name).mkdir()
    return stack, Release(stack, root / name, *args)


def check_cluster(root):
    stack, r = release(root, "cluster", *CLUSTER, "--set", "router.enabled=true")
    with stack:
        assert len(r.pods) == 5, f"expected 3 members and 2 routers: {sorted(r.pods)}"
        processes = {pod: r.start(pod) for pod in r.pods}
        for pod, process in processes.items():
            r.wait_ready(pod, process)
        router, member = "smoke-reddb-router-0", "smoke-reddb-cluster-2"
        r.query(router, "CREATE TABLE boot (id INTEGER PRIMARY KEY, v TEXT)")
        r.query(router, "INSERT INTO boot (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        for pod in (router, member):
            rows = r.query(pod, "SELECT id, v FROM boot ORDER BY id")
            assert [(x["id"], x["v"]) for x in rows] == [(1, "a"), (2, "b"), (3, "c")], (pod, rows)
        for pod, process in processes.items():
            assert process.poll() is None, f"{pod} exited after serving"


def check_primary_replica(root, name, anonymous, *args):
    stack, r = release(root, name, "-f", str(CHART / "ci" / "primary-replica-values.yaml"),
                       "--set", "replica.replicaCount=1", *args)
    with stack:
        pods = ("smoke-reddb-primary-0", "smoke-reddb-replica-0")
        for pod in pods:
            r.wait_ready(pod, r.start(pod))
        for pod in pods:
            status, body = r.request(pod, "/query", "SELECT 1 AS x")
            assert status == (200 if anonymous else 401), f"{name}: {pod}: {status} {body[:300]}"


def check_refused(root, name, pod, expected, *args):
    """The pod must exit on its own instead of serving."""
    stack, r = release(root, name, *args)
    with stack:
        process = r.start(pod)
        try:
            code = process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"{name}: expected {pod} to refuse to start:\n{r.log(pod)[-2000:]}")
        assert code != 0 and re.search(expected, r.log(pod)), f"{name}: {code}\n{r.log(pod)[-2000:]}"


def check_standalone(root, name, anonymous, *args):
    stack, r = release(root, name, *args)
    with stack:
        pod = "smoke-reddb-primary-0"
        r.wait_ready(pod, r.start(pod))
        status, body = r.request(pod, "/query", "CREATE TABLE boot (id INTEGER)")
        assert status == (200 if anonymous else 401), f"{name}: {status} {body[:300]}"


def main():
    passphrase = extra_env({"REDDB_VAULT_PASSPHRASE": CREDENTIALS["REDDB_VAULT_PASSPHRASE"]})
    for number in range(1, ROUNDS + 1):
        with tempfile.TemporaryDirectory(prefix="reddb-helm-", ignore_cleanup_errors=True) as temp:
            root = Path(temp)
            check_cluster(root)
            check_standalone(root, "standalone", True)
            # Credentials next to the auth.enabled=false default must keep the image's required auth.
            check_standalone(root, "extra-env-credentials", False, *extra_env(CREDENTIALS))
            check_standalone(root, "auth-enabled", False, "--set", "auth.enabled=true", *passphrase)
            check_refused(root, "auth-without-vault-key", "smoke-reddb-primary-0",
                          "requires --bootstrap-cert-out", "--set", "auth.enabled=true")
            check_primary_replica(root, "primary-replica", True)
            check_primary_replica(root, "primary-replica-auth", False,
                                  "--set", "auth.enabled=true", *passphrase)
            check_refused(root, "cluster-certificate", "smoke-reddb-cluster-0", "cluster-shaped boot",
                          *CLUSTER, "--set", "auth.vault.enabled=true",
                          "--set", f"auth.vault.certificate.value={'ab' * 32}")
        print(f"round {number}/{ROUNDS}: rendered pods booted with the release image ENV", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=1)
    options = parser.parse_args()
    BINARY, ROUNDS = str(options.binary.resolve(strict=True)), options.rounds
    main()
