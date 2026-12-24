"""Compare two Linux RedDB builds on a designated Kubernetes worker."""
import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

from report import write_report

HERE = Path(__file__).resolve().parent
ARCH = {"arm64": "aarch64", "amd64": "x86_64"}
RUST = "rust:1.100.1-slim-bookworm"
PYTHON = "python:3.12-slim-trixie"


def artifact(value, arch):
    if not re.fullmatch(r"v\d+\.\d+\.\d+", value):
        path = Path(value)
        return {"name": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    name = "red-linux-" + ARCH[arch]
    cmd = ["gh", "release", "view", value, "--repo", "reddb-io/reddb", "--json", "assets"]
    assets = json.loads(subprocess.check_output(cmd, timeout=60))["assets"]
    asset = next((a for a in assets if a["name"] == name), None)
    if not asset or not re.fullmatch("sha256:[0-9a-f]{64}", asset.get("digest") or ""):
        raise ValueError(f"Missing GitHub SHA-256 for {value}/{name}")
    return {
        "name": value,
        "sha256": asset["digest"][7:],
        "url": f"https://github.com/reddb-io/reddb/releases/download/{value}/{name}",
    }


def pod(hostname, arch, source):
    def container(name, image, command, cpu):
        return dict(
            name=name,
            image=image,
            command=command,
            workingDir="/lab",
            env=[dict(name=k, value="/lab") for k in ("HOME", "TMPDIR")],
            volumeMounts=[dict(name="work", mountPath="/lab")],
            resources=dict(
                requests=dict(cpu=cpu, memory="512Mi"), limits=dict(cpu="3", memory="1Gi")
            ),
            securityContext=dict(
                allowPrivilegeEscalation=False,
                readOnlyRootFilesystem=True,
                capabilities={"drop": ["ALL"]},
            ),
        )

    encoded = base64.b64encode(source).decode()
    build = (
        f"echo {encoded} | base64 -d > paced.rs\nrustc --edition=2021 -O -C panic=abort paced.rs"
    )
    spec = dict(
        restartPolicy="Never",
        activeDeadlineSeconds=2700,
        terminationGracePeriodSeconds=3,
        nodeSelector={
            "kubernetes.io/hostname": hostname,
            "kubernetes.io/os": "linux",
            "kubernetes.io/arch": arch,
        },
        enableServiceLinks=False,
        automountServiceAccountToken=False,
        securityContext=dict(
            runAsNonRoot=True,
            runAsUser=10001,
            runAsGroup=10001,
            fsGroup=10001,
            seccompProfile=dict(type="RuntimeDefault"),
        ),
        volumes=[dict(name="work", emptyDir=dict(medium="Memory", sizeLimit="384Mi"))],
        initContainers=[container("driver", RUST, ["sh", "-ec", build], "500m")],
        containers=[container("bench", PYTHON, ["sleep", "2700"], "2")],
    )
    return dict(
        apiVersion="v1",
        kind="Pod",
        spec=spec,
        metadata=dict(generateName="reddb-perf-", labels={"app": "reddb-perf"}),
    )


@contextmanager
def temporary_pod(k, manifest):
    created = json.loads(k("create", "-f", "-", "-o", "json", input=json.dumps(manifest).encode()))
    name = created["metadata"]["name"]
    print(f"Created {name}", file=sys.stderr, flush=True)
    try:
        k("wait", "--for=condition=Ready", "--timeout=240s", "pod/" + name, timeout=255)
        yield name
    finally:
        current = k("get", "pod", name, "--ignore-not-found", "-o", "json")
        if current:
            if json.loads(current)["metadata"]["uid"] != created["metadata"]["uid"]:
                raise RuntimeError("Pod UID changed, refusing deletion")
            k("delete", "pod", name, "--timeout=60s", timeout=75)


def run(args):
    def k(*options, timeout=60, **kwargs):
        cmd = ["kubectl", "--context", args.context, "-n", args.namespace, *options]
        return subprocess.run(
            cmd, check=True, timeout=timeout, stdout=subprocess.PIPE, **kwargs
        ).stdout

    node = json.loads(k("get", "node", args.node, "-o", "json"))
    labels = node["metadata"]["labels"]
    arch = labels["kubernetes.io/arch"]
    if arch not in ARCH or labels["kubernetes.io/os"] != "linux":
        raise ValueError("Expected a Linux arm64 or amd64 worker")
    builds = {"A": args.base} if args.sweep else {"A": args.base, "B": args.candidate}
    sources = {
        name: (HERE / name).read_text(encoding="utf-8").encode()
        for name in ("paced.rs", "measure.py")
    }
    config = dict(
        node=args.node,
        arch=arch,
        control=None if args.sweep else args.control or "A",
        sweep=args.sweep,
        smoke=args.smoke,
        started=datetime.now(timezone.utc).isoformat(),
        sources={n: hashlib.sha256(data).hexdigest() for n, data in sources.items()},
        artifacts={arm: artifact(value, arch) for arm, value in builds.items()},
    )
    args.out.mkdir(parents=True, exist_ok=False)
    manifest = pod(labels["kubernetes.io/hostname"], arch, sources["paced.rs"])
    with temporary_pod(k, manifest) as name:
        for arm, spec in config["artifacts"].items():
            if "url" not in spec:
                with open(builds[arm], "rb") as binary:
                    k(
                        "exec",
                        "-i",
                        name,
                        "-c",
                        "bench",
                        "--",
                        "sh",
                        "-ec",
                        f"cat > {arm}",
                        stdin=binary,
                        timeout=240,
                    )
        encoded = base64.b64encode(json.dumps(config).encode()).decode()
        raw = k(
            "exec",
            "-i",
            name,
            "-c",
            "bench",
            "--",
            "python",
            "-u",
            "-",
            encoded,
            input=sources["measure.py"],
            timeout=2600,
        )
        status = json.loads(k("get", "pod", name, "-o", "json"))["status"]
        containers = status["initContainerStatuses"] + status["containerStatuses"]
        if any(c["restartCount"] for c in containers):
            raise ValueError("Container restarted during measurement")
        config["images"] = {c["name"]: c["imageID"] for c in containers}
        header, rows = raw.split(b"\n", 1)
        config["runtime"] = json.loads(header)
        (args.out / "samples.jsonl").write_bytes(rows)
        (args.out / "run.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
    write_report(args.out)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for flag in ("context", "namespace", "node", "base"):
        cli.add_argument("--" + flag, required=True)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--candidate")
    mode.add_argument(
        "--sweep", action="store_true", help="Compare 2 vs 3 execution workers on the base build"
    )
    cli.add_argument("--out", type=Path, required=True)
    cli.add_argument("--control", choices=["A", "B"])
    cli.add_argument("--smoke", action="store_true", help="Short wire validation only")
    args = cli.parse_args()
    if args.sweep and args.control:
        cli.error("--control requires --candidate")
    run(args)
