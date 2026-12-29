import argparse
from datetime import datetime
import json
import os
import subprocess

from release_artifacts import api, require, selection, verify_source


def elapsed(jobs, end):
    starts = [j["started_at"] for j in jobs if j["conclusion"] != "skipped" and j["started_at"]
              and j["name"].startswith(("Build linux-", "Build windows-", "Build macos-", "Build Node addon ",
                                        "Verify crates.io packaging", "Driver tests (", "nano", "browser"))]
    require(starts, "Missing source build jobs")
    seconds = (datetime.fromisoformat(end) - min(map(datetime.fromisoformat, starts))).total_seconds()
    require(seconds >= 0, "Build started after publication")
    return int(seconds)


def jobs_for(run_id):
    repo = os.environ["GITHUB_REPOSITORY"]
    pages = subprocess.check_output(["gh", "api", "--paginate", "--slurp",
                                     f"repos/{repo}/actions/runs/{run_id}/jobs?filter=all&per_page=100"])
    return [job for page in json.loads(pages) for job in page["jobs"]]


def measure(run_id):
    run = api(f"runs/{run_id}")
    require(run["path"] == ".github/workflows/release.yml" and run["event"] in ("push", "workflow_dispatch")
            and run["head_branch"].startswith("v") and run["status"] == "completed"
            and run["conclusion"] == "success", "Expected a successful Release tag run")
    jobs = jobs_for(run_id)
    require(any(j["name"] == "GitHub Release" and j["conclusion"] == "success" for j in jobs),
            "Missing successful publication")
    tag = "refs/tags/" + run["head_branch"]
    sha = subprocess.check_output(["git", "rev-parse", "--verify", tag + "^{commit}"], text=True).strip()
    require(sha == run["head_sha"], "Local tag does not match the published commit")
    receipt = selection(tag)
    if receipt:
        source_id, _ = receipt
        source = jobs_for(source_id)
        verify_source(api(f"runs/{source_id}"), source, os.environ["GITHUB_REPOSITORY"], sha, run["head_branch"][1:])
        jobs.extend(source)
    return elapsed(jobs, run["updated_at"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run_id", type=int)
    os.environ.setdefault("GITHUB_REPOSITORY", "reddb-io/reddb")
    seconds = measure(parser.parse_args().run_id)
    over = seconds > 20 * 60
    print(f"First build to release completion {seconds // 60}m {seconds % 60:02d}s "
          f"({'over' if over else 'within'} 20m)")
    raise SystemExit(int(over))
