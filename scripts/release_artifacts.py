"""Bind a stable release tag to the native archives of one build-only run."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from zipfile import ZipFile


def require(condition, message):
    if not condition:
        raise ValueError(message)


def api(path):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/actions/{path}"]))


def selection(ref):
    # A lightweight tag points to a commit. Never parse the commit message.
    line = subprocess.check_output(
        ["git", "for-each-ref", "--format=%(objecttype)%0a%(contents)", ref], text=True
    )
    kind, _, body = line.partition("\n")
    require(kind in ("tag", "commit"), "Missing release tag")
    if kind == "commit":
        return None
    markers = [s.strip() for s in body.splitlines() if s.strip().lower().startswith("reddb-build:")]
    if not markers:
        return None
    match = re.fullmatch(r"RedDB-Build: ([1-9][0-9]*) ([0-9a-f]{64})", markers[0])
    require(len(markers) == 1 and match, "Expected one RedDB-Build: RUN_ID SHA256 trailer")
    return match.groups()


def verify_source(run, jobs, repo, sha, version):
    require(run["repository"]["full_name"] == run["head_repository"]["full_name"] == repo
            and run["head_sha"] == sha and run["path"] == ".github/workflows/release.yml"
            and run["event"] == "workflow_dispatch" and run["run_attempt"] == 1
            and run["status"] == "completed" and run["conclusion"] == "success",
            "Expected a successful first-attempt Release dispatch on this repository and commit")
    require(any(j["name"] == f"Record native release artifacts for v{version}" and j["conclusion"] == "success"
                for j in jobs), "Missing successful build-only qualification")


def inventory(rows, artifacts):
    names = {row["asset_name"] for row in rows}
    names.update("addon-" + row["asset_name"] for row in rows if not row["cross"])
    result = {}
    for artifact in artifacts:
        name = artifact["name"]
        if name not in names:
            continue
        digest = artifact.get("digest") or ""
        require(name not in result and not artifact["expired"] and artifact["size_in_bytes"] > 0
                and re.fullmatch(r"sha256:[0-9a-f]{64}", digest), f"Invalid archive for {name}")
        result[name] = {"id": artifact["id"], "digest": digest}
    require(result.keys() == names, f"Missing archives: {sorted(names - result.keys())}")
    return result


def fingerprint(repo, sha, version, rows, archives):
    data = json.dumps([repo, sha, version, rows, archives], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


def restore(name, archive):
    if name.startswith("addon-"):
        files = {"reddb-node-" + name.removeprefix("addon-") + ".node"}
    else:
        suffix = ".exe" if name.startswith("windows-") else ""
        files = {f"{binary}-{name}{suffix}" for binary in ("red", "red_client")}
        if not name.endswith("-static"):
            files.add(f"reddb-ffi-{name}.tar.gz")
    files |= {f + ".sha256" for f in files}
    repo = os.environ["GITHUB_REPOSITORY"]
    with tempfile.TemporaryFile() as tmp:
        subprocess.run(["gh", "api", f"repos/{repo}/actions/artifacts/{archive['id']}/zip"],
                       stdout=tmp, check=True)
        tmp.seek(0)
        digest = hashlib.sha256()
        for block in iter(lambda: tmp.read(1024 * 1024), b""):
            digest.update(block)
        require("sha256:" + digest.hexdigest() == archive["digest"], f"Digest mismatch for {name}")
        with ZipFile(tmp) as z:
            require(sorted(z.namelist()) == sorted(files), f"Unexpected files in {name}")
            for filename in files:
                with z.open(filename) as source, open(filename, "xb") as dest:
                    shutil.copyfileobj(source, dest)
                if filename.startswith(("red-", "red_client-")) and not filename.endswith(".sha256"):
                    Path(filename).chmod(0o755)


def main(mode):
    env = os.environ
    if mode == "restore":
        name = env["ARCHIVE_NAME"]
        restore(name, json.loads(env["ARCHIVES"])[name])
        return

    repo, sha, version = env["GITHUB_REPOSITORY"], env["GITHUB_SHA"], env["VERSION"]
    rows = json.loads(env["MATRIX"])["include"]
    if mode == "record":
        if env["GITHUB_RUN_ATTEMPT"] != "1" or json.loads(Path("package.json").read_text())["version"] != version:
            print("Only a fresh build of the committed version can be promoted.")
            return
        run_id = env["GITHUB_RUN_ID"]
    else:
        require(mode == "plan" and env["GITHUB_REF"] == "refs/tags/v" + version, "Wrong release ref")
        chosen = selection(env["GITHUB_REF"])
        if not chosen:
            print("No RedDB-Build trailer, building from source.")
            return
        run_id, expected = chosen
        verify_source(api(f"runs/{run_id}"), api(f"runs/{run_id}/jobs?per_page=100")["jobs"], repo, sha, version)

    artifacts = api(f"runs/{run_id}/artifacts?per_page=100")["artifacts"]
    # A failed optional platform must not turn a normal build-only run red.
    if mode == "record":
        available = {item["name"] for item in artifacts}
        for row in rows:
            name = row["asset_name"]
            if row.get("optional") and (name not in available or "addon-" + name not in available):
                print(f"Optional platform {name} incomplete. Use a regular tag to rebuild.")
                return
    archives = inventory(rows, artifacts)
    digest = fingerprint(repo, sha, version, rows, archives)
    if mode == "record":
        with open(env["GITHUB_STEP_SUMMARY"], "a") as out:
            print("After this run succeeds, include this line in the annotated tag for this commit:\n", file=out)
            print(f"    RedDB-Build: {run_id} {digest}", file=out)
    else:
        require(digest == expected, "Release version, platform matrix or archive identity changed")
        print(f"Promoting {len(archives)} native archives from run {run_id} at {sha}")
        with open(env["GITHUB_OUTPUT"], "a") as out:
            print("archives=" + json.dumps(archives, separators=(",", ":")), file=out)


if __name__ == "__main__":
    main(sys.argv[1])
