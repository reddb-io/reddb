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
# Secrets that operators create. The chart only refers to them.
OPERATOR_SECRETS = {"reddb-vault": {"vault-passphrase": CREDENTIALS["REDDB_VAULT_PASSPHRASE"]}}
API_KEY_DIR = "/run/secrets/reddb-replication/"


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
    secrets = dict(OPERATOR_SECRETS)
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
        self.pods, self.ports, self.processes = {}, {}, {}
        self.keys = root / "replication-keys"
        self.keys.mkdir()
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
        if value.startswith(API_KEY_DIR):
            return (self.keys / value.removeprefix(API_KEY_DIR)).as_posix()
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
        self.processes[pod] = process
        return process

    def restart(self, pod):
        self.processes[pod].kill()
        self.processes[pod].wait(timeout=15)
        self.wait_ready(pod, self.start(pod))

    def log(self, pod):
        return (self.root / f"{pod}.log").read_text(encoding="utf-8", errors="replace")

    def request(self, pod, path, payload=None, token=None):
        """GET, or POST `payload`: a SQL string or a JSON body."""
        connection = http.client.HTTPConnection("127.0.0.1", self.ports[pod][5000], timeout=15)
        try:
            body = {"query": payload} if isinstance(payload, str) else payload
            headers = {"Content-Type": "application/json"}
            if token:
                headers["Authorization"] = f"Bearer {token}"
            connection.request("POST" if body else "GET", path, body and json.dumps(body), headers)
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

    def login(self, pod):
        secret = next(d["stringData"] for d in self.docs
                      if d["kind"] == "Secret" and "password" in d["stringData"])
        status, body = self.request(pod, "/auth/login", {k: secret[k] for k in ("username", "password")})
        assert status == 200, f"{pod}: login: {status} {body[:300]}"
        return json.loads(body)["token"]

    def query(self, pod, sql, token=None):
        status, body = self.request(pod, "/query", sql, token)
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


def replicate(r, primary, replicas, tokens):
    """A row written on the primary must reach every replica, which stays read-only."""
    r.query(primary, "CREATE TABLE boot (id INTEGER PRIMARY KEY, v TEXT)", tokens[primary])
    r.query(primary, "INSERT INTO boot (id, v) VALUES (1, 'a')", tokens[primary])
    roles = [json.loads(r.request(pod, "/replication/status", token=tokens[pod])[1]).get("role")
             for pod in (primary, *replicas)]
    assert roles == ["primary"] + ["replica"] * len(replicas), roles
    for pod in replicas:
        deadline, last = time.monotonic() + 60, None
        while last != (200, 1):
            assert time.monotonic() < deadline, f"{pod}: row not replicated ({last}):\n{r.log(pod)[-2000:]}"
            status, body = r.request(pod, "/query", "SELECT id, v FROM boot", tokens[pod])
            last = status, body.count('"v":"a"')
            time.sleep(0.2)
        status, body = r.request(pod, "/query", "INSERT INTO boot (id, v) VALUES (2, 'b')", tokens[pod])
        assert status >= 400, f"{pod} accepted a write: {body[:300]}"


def create_replica_credentials(r, primary, replicas, token):
    """The "Replica credentials" steps of charts/reddb/README.md."""
    def post(path, body):
        status, text = r.request(primary, path, body, token)
        assert status in (200, 201), f"{path}: {status} {text[:300]}"
        return json.loads(text)

    policy = json.dumps({"id": "replication", "version": 1, "statements": [
        {"effect": "allow", "actions": ["cluster:replication:stream", "cluster:replication:ack"],
         "resources": ["cluster:replication"]}]})
    r.query(primary, f"CREATE POLICY 'replication' AS '{policy}'", token)
    keys = {}
    for pod in replicas:
        post("/auth/users", {"username": pod, "password": f"{pod}-password", "role": "read"})
        keys[pod] = post("/auth/api-keys", {"username": pod, "name": "replication", "role": "read"})["key"]
        r.query(primary, f"ATTACH POLICY 'replication' TO USER \"{pod}\"", token)
    return keys


def check_primary_replica(root, name, authenticated, *args):
    stack, r = release(root, name, "-f", str(CHART / "ci" / "primary-replica-values.yaml"),
                       "--set", "replica.replicaCount=2", *args)
    with stack:
        primary, *replicas = sorted(r.pods)
        assert len(replicas) == 2, sorted(r.pods)
        r.wait_ready(primary, r.start(primary))
        token = None
        if authenticated:
            token = r.login(primary)
            for pod, key in create_replica_credentials(r, primary, replicas, token).items():
                (r.keys / pod).write_text(key, encoding="utf-8")
        processes = {pod: r.start(pod) for pod in replicas}
        for pod, process in processes.items():
            r.wait_ready(pod, process)
        # Sessions are local to a server; the users come from the primary.
        replicate(r, primary, replicas,
                  {pod: r.login(pod) if authenticated else None for pod in (primary, *replicas)})
        for pod in (replicas[0], primary):
            r.restart(pod)
        r.query(primary, "SELECT id FROM boot", r.login(primary) if authenticated else None)
        for pod in (primary, *replicas):
            status, body = r.request(pod, "/query", "SELECT 1 AS x")
            assert status == (401 if authenticated else 200), f"{name}: {pod}: {status} {body[:300]}"


def check_replica_without_key(root):
    """An authenticated replica must not serve an empty database when its key is wrong."""
    stack, r = release(root, "replica-without-key", "-f", str(CHART / "ci" / "primary-replica-values.yaml"),
                       "--set", "replica.replicaCount=1")
    with stack:
        primary, replica = sorted(r.pods)
        r.wait_ready(primary, r.start(primary))
        (r.keys / replica).write_text("not-a-key", encoding="utf-8")
        process = r.start(replica)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and process.poll() is None:
            try:
                status = r.request(replica, "/health/ready")[0]
            except OSError:
                status = None
            assert status != 200, f"{replica} became ready without a valid key"
            time.sleep(0.2)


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
        if name == "standalone":
            r.query(pod, "CREATE TABLE kept (id INTEGER)", r.login(pod))
            r.restart(pod)
            r.query(pod, "SELECT id FROM kept", r.login(pod))


def main():
    anonymous = ["--set", "auth.enabled=false"]
    vault = ["--set", "auth.vaultPassphrase.existingSecret=reddb-vault"]
    for number in range(1, ROUNDS + 1):
        with tempfile.TemporaryDirectory(prefix="reddb-helm-", ignore_cleanup_errors=True) as temp:
            root = Path(temp)
            check_cluster(root)
            check_standalone(root, "standalone", False, *vault)
            check_standalone(root, "standalone-anonymous", True, *anonymous)
            check_standalone(root, "passphrase-in-extra-env", False, *extra_env(
                {"REDDB_VAULT_PASSPHRASE": CREDENTIALS["REDDB_VAULT_PASSPHRASE"]}))
            # Credentials next to auth.enabled=false must keep the image's required auth.
            check_standalone(root, "extra-env-credentials", False, *anonymous, *extra_env(CREDENTIALS))
            check_refused(root, "vault-key-missing", "smoke-reddb-primary-0",
                          "requires --bootstrap-cert-out",
                          "--set", "config.extraEnvFrom[0].secretRef.name=unrelated")
            # With quorum, the credentials are created before any replica can acknowledge.
            check_primary_replica(root, "primary-replica", True,
                                  "--set", "replication.commitPolicy=quorum")
            check_primary_replica(root, "primary-replica-anonymous", False, *anonymous)
            check_replica_without_key(root)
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
