"""Measure published RedDB layers and run Trivy on each immutable platform image."""

import json
import os
from pathlib import Path
import subprocess
import sys

TRIVY = "aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def platforms(image):
    index = json.loads(docker("buildx", "imagetools", "inspect", "--raw", image))
    path, _, digest = image.partition("@")
    repo = path if digest else path.rsplit(":", 1)[0]
    # BuildKit also emits unknown/unknown attestation descriptors.
    targets = [
        (m["platform"]["architecture"], repo + "@" + m["digest"])
        for m in index["manifests"] if m.get("platform", {}).get("os") == "linux"
    ]
    if not targets:
        raise ValueError(f"No Linux images in {image}")
    return targets


def check(images):
    rows = [
        "| Image | Platform | Compressed layers (MiB) | Docker inspect (MiB) |",
        "| --- | --- | ---: | ---: |",
    ]
    targets = []
    for image in images:
        for arch, ref in platforms(image):
            platform = "linux/" + arch
            manifest = json.loads(docker("buildx", "imagetools", "inspect", "--raw", ref))
            compressed = sum(layer["size"] for layer in manifest["layers"])
            docker("pull", "--quiet", "--platform", platform, ref)
            local = int(docker("image", "inspect", "--format", "{{.Size}}", ref))
            rows.append(f"| {ref} | {platform} | {compressed / 2**20:.2f} | {local / 2**20:.2f} |")
            if local >= int(os.environ.get("IMAGE_LIMIT_MIB", "100")) * 2**20:
                print(f"::warning::{ref} exceeds the Docker image size budget on {platform}")
            targets.append((platform, ref))

    report = "\n".join(rows) + "\n"
    print(report, flush=True)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
            summary.write(report)

    failed = False
    for platform, ref in targets:
        print(f"Scanning {ref} ({platform})", flush=True)
        result = subprocess.run([
            "docker", "run", "--rm", "-v", "reddb-trivy-cache:/root/.cache/trivy",
            TRIVY, "image", "--timeout", "15m", "--image-src", "remote", "--platform", platform,
            "--cache-backend", "memory", "--no-progress",
            "--scanners", "vuln", "--severity", "HIGH,CRITICAL", "--exit-code", "1", ref,
        ])
        failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    sys.exit(check(sys.argv[1:] or ["ghcr.io/reddb-io/reddb:latest", "ghcr.io/reddb-io/reddb-client:latest"]))
