"""Run the opt-in failover gate inside a disposable Docker-hosted K3s cluster."""

import argparse
import concurrent.futures
import gzip
import hashlib
import json
import secrets
import signal
import subprocess
import tempfile
import time
from pathlib import Path

SOURCE = Path(__file__).resolve().parent
K3S = "rancher/k3s:v1.32.5-k3s1"
PYTHON = "python:3.12-slim-trixie"
WORKERS = ["mirror-1", "mirror-2", "mirror-3"]
NAMESPACE = "reddb-chaos"


def docker(*args, data=None, timeout=150):
    return subprocess.check_output(["docker", *args], input=data, timeout=timeout).decode().strip()


def pod(name):
    member = name in WORKERS
    memory = "2Gi" if member else "512Mi"
    disk = "6500Mi" if member else "300Mi"
    return dict(
        apiVersion="v1", kind="Pod", metadata=dict(name=name, namespace=NAMESPACE),
        spec=dict(
            automountServiceAccountToken=False, enableServiceLinks=False,
            restartPolicy="Never", activeDeadlineSeconds=5400, terminationGracePeriodSeconds=3,
            securityContext=dict(fsGroup=10001, runAsUser=10001, runAsGroup=10001,
                                 runAsNonRoot=True, seccompProfile=dict(type="RuntimeDefault")),
            volumes=[dict(name="scratch", emptyDir=dict(sizeLimit=disk))],
            containers=[dict(
                name="lab", image=PYTHON, imagePullPolicy="Never", workingDir="/work",
                command=["python", "-u", "-c", "import time; time.sleep(5400)"],
                env=[dict(name=key, value="/work") for key in ("HOME", "TMPDIR")],
                securityContext=dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True,
                                     capabilities=dict(drop=["ALL"])),
                resources={
                    "requests": {"cpu": "1" if member else "400m",
                                 "memory": "512Mi" if member else "128Mi",
                                 "ephemeral-storage": "512Mi" if member else "128Mi"},
                    "limits": {"cpu": "2" if member else "1", "memory": memory,
                               "ephemeral-storage": disk},
                },
                volumeMounts=[dict(name="scratch", mountPath="/work")],
            )],
        ),
    )


def provision(cluster, binary, digest, affinity):
    # All kubectl calls use the disposable server's built-in client.
    k = ["exec", "-i", cluster, "kubectl"]
    for _ in range(90):
        if subprocess.run(["docker", *k, "get", "node", "chaos"], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, timeout=30).returncode == 0:
            break
        time.sleep(2)
    docker(*k, "wait", "node", "chaos", "--for=condition=Ready", "--timeout=120s")
    with subprocess.Popen(["docker", "save", PYTHON], stdout=subprocess.PIPE) as image:
        subprocess.run(["docker", "exec", "-i", cluster, "ctr", "images", "import", "-"],
                       stdin=image.stdout, check=True, timeout=120)
        image.stdout.close()
        if image.wait(timeout=30):
            raise RuntimeError("docker save failed")
    docker(*k, "create", "namespace", NAMESPACE)
    k += ["-n", NAMESPACE]
    docker(*k, "wait", "--for=create", "serviceaccount/default", "--timeout=60s")
    policy = dict(
        apiVersion="networking.k8s.io/v1", kind="NetworkPolicy",
        metadata=dict(name="lab-only", namespace=NAMESPACE),
        spec=dict(podSelector={}, policyTypes=["Ingress", "Egress"],
                  ingress=[{"from": [dict(podSelector={})]}], egress=[{"to": [dict(podSelector={})]}]),
    )
    names = WORKERS + ["client"]
    spec = dict(apiVersion="v1", kind="List", items=[policy, *map(pod, names)])
    docker(*k, "create", "-f", "-", data=json.dumps(spec).encode())
    docker(*k, "wait", "--for=condition=Ready", "pods", "--all", "--timeout=130s")
    pods = json.loads(docker(*k, "get", "pods", "-o", "json"))["items"]
    addresses = {p["metadata"]["name"]: p["status"]["podIP"] for p in pods}
    secret = secrets.token_hex(32)
    unpack = """
import gzip, hashlib, pathlib, sys
data = gzip.decompress(sys.stdin.buffer.read())
assert hashlib.sha256(data).hexdigest() == sys.argv[2]
path = pathlib.Path(sys.argv[1])
path.write_bytes(data)
path.chmod(0o700)
"""
    image = gzip.compress(binary.read_bytes(), 1)
    with tempfile.TemporaryDirectory() as temp:
        load = Path(temp) / "load"
        subprocess.run(["cc", "-O2", SOURCE / "load.c", "-o", load], check=True)

        def deploy(name):
            command = [*k, "exec", "-i", name, "--", "python", "-c", unpack]

            def put(target, data):
                docker(*command, target, hashlib.sha256(data).hexdigest(), data=gzip.compress(data))

            config = dict(secret=secret, nodes=[addresses[n] for n in WORKERS],
                          client=addresses["client"], name=name, sha=digest, cpus=affinity.get(name))
            put("config", json.dumps(config).encode())
            if name == "client":
                put("client.py", (SOURCE / "client.py").read_bytes())
                put("native.py", (SOURCE / "native.py").read_bytes())
                return
            put("load", load.read_bytes())
            put("node.py", (SOURCE / "node.py").read_bytes())
            docker(*command, "red", digest, data=image, timeout=300)
            docker(*k, "exec", name, "--", "python", "-c", """
import subprocess
with open('node.log', 'ab') as log:
    subprocess.Popen(['python', '-u', 'node.py'], stdin=subprocess.DEVNULL,
                     stdout=log, stderr=log, start_new_session=True)
""")

        with concurrent.futures.ThreadPoolExecutor(len(names)) as pool:
            list(pool.map(deploy, names))
    # Pod readiness precedes the controller process. Probe from the actual
    # client before any case starts, without repeating a control or SQL call.
    docker(*k, "exec", "client", "--", "python", "-c", """
import json, socket, time
from pathlib import Path
deadline = time.monotonic() + 15
for node in json.loads(Path("config").read_bytes())["nodes"]:
    while True:
        try:
            with socket.create_connection((node, 8080), timeout=1):
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.1)
""")
    return k


def exercise(k, output, name, gap):
    trace = output / (name + ".jsonl")
    with trace.open("xb") as log:
        process = subprocess.run(
            ["docker", *k, "exec", "client", "--", "python", "-u", "client.py", name, str(gap)],
            stdout=log, timeout=480,
        )
    # Keep bounded diagnostics even if the client exits before reporting a result.
    for worker in WORKERS:
        logs = docker(*k, "exec", worker, "--", "python", "-c", """
from pathlib import Path
import sys
for path in sorted(Path(sys.argv[1]).glob('*.log')):
    print(path.name)
    with path.open('rb') as handle:
        handle.seek(max(0, path.stat().st_size - 256 * 1024))
        print(handle.read().decode(errors='replace'))
""", name)
        (output / f"{name}-{worker}.log").write_text(logs)
    events = [json.loads(line) for line in trace.read_text().splitlines()]
    if process.returncode or not events or events[-1]["stage"] != "done":
        return dict(name=name, issues=["client exited before completion"], errors=1, cycles=[])
    return events[-1]["result"]


def run(args):
    affinity = {}
    if args.cpu_pairs:
        affinity = {name: list(map(int, pair.split(",")))
                    for name, pair in zip(WORKERS, args.cpu_pairs, strict=True)}
        cpus = {cpu for pair in affinity.values() for cpu in pair}
        if len(cpus) != 6 or min(cpus) < 0 or any(len(p) != 2 for p in affinity.values()):
            raise ValueError("supply three disjoint pairs of logical CPU IDs")
    output = args.evidence
    output.mkdir(exist_ok=False)
    digest = hashlib.sha256(args.red.read_bytes()).hexdigest()
    name = "reddb-chaos-" + secrets.token_hex(8)
    label = "reddb.chaos=" + name
    summary = dict(sha256=digest, lab=name, rounds=args.rounds, affinity=affinity, cases=[], cleaned=False)

    def save():
        (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    save()
    network = cluster = None
    try:
        network = docker("network", "create", "--label", label, name)
        cluster = docker(
            "create", "--name", name, "--label", label, "--network", name,
            "--privileged", "--cgroupns=private", "--tmpfs", "/run", "--tmpfs", "/var/run",
            "--pull=never", K3S, "server", "--node-name=chaos", "--flannel-backend=host-gw",
            "--disable=traefik,servicelb,metrics-server,local-storage,coredns",
            "--disable-helm-controller", "--disable-cloud-controller",
        )
        docker("start", cluster)
        k = provision(cluster, args.red, digest, affinity)
        summary["native"] = exercise(k, output, "native", 0)
        print(summary["native"], flush=True)
        save()
        for attempt in range(1, args.rounds + 1):
            for mode, gap in (("early", 400), ("standard", 2688)):
                item = exercise(k, output, f"{mode}-{attempt}", gap)
                summary["cases"].append(item)
                print(item, flush=True)
                save()
        drops = [c for case in summary["cases"] for c in case["cycles"]]
        summary["drops"] = len(drops)
        summary["under_2s"] = sum(c["ack"] < 2 for c in drops)
        if args.partition:
            summary["partition"] = exercise(k, output, "partition", 0)
            print(summary["partition"], flush=True)
        summary["passed"] = (
            not summary["native"]["issues"]
            and all(not item["issues"] for item in summary["cases"])
            and (not args.partition or not summary["partition"]["issues"])
        )
        return 0 if summary["passed"] else 1
    finally:
        # IDs originate exclusively from this invocation's successful create calls.
        if cluster:
            docker("rm", "-f", "-v", cluster)
        if network:
            docker("network", "rm", network)
        summary["cleaned"] = not any(docker(*cmd, "--filter", "label=" + label)
                                     for cmd in [("ps", "-aq"), ("network", "ls", "-q")])
        save()
        if not summary["cleaned"]:
            raise RuntimeError(f"cleanup failed for {name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("red", type=Path)
    parser.add_argument("evidence", type=Path, help="a new directory for traces and summary.json")
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 11))
    parser.add_argument("--partition", action="store_true", help="also isolate the live leader over gRPC")
    parser.add_argument("--cpu-pairs", nargs=3, help="pin server and stress workers together per pod, e.g. 1,5 2,6 3,7")
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    raise SystemExit(run(parser.parse_args()))
