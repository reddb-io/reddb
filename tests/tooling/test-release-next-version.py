#!/usr/bin/env python3
"""Releases a version in a real Git repository with a stand-in for gh. No network."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
SCRIPTS = Path(__file__).resolve().parents[2] / "scripts/release"
GH = r'''#!/usr/bin/env python3
import json, os, subprocess, sys
from pathlib import Path
path = Path(os.environ["GH_STATE"])
state = json.loads(path.read_text())
args = sys.argv[1:]
state["calls"].append(args)
def git(*command):
    return subprocess.check_output(["git", "-C", state["other"], *command], text=True).strip()
def finish(output="", code=0):
    path.write_text(json.dumps(state))
    if output:
        print(output)
    raise SystemExit(code)
if args[:2] == ["run", "list"]:
    workflow = args[args.index("--workflow") + 1]
    if workflow == "quick-checks.yml":
        assert args[args.index("--commit") + 1] == state["head"], args
        finish("7" if state["checked"] else "")
    finish("" if "--branch" in args else "\n".join(state["releases"]))
if args[0] == "api":
    finish(state["last_job"])
if args[:3] == ["workflow", "run", "quick-checks.yml"]:
    assert args[args.index("--ref") + 1] == "changeset-release/main", args
    state["checked"] = True
    finish()
if args[:3] == ["workflow", "run", "release.yml"]:
    state["released"].append(args[args.index("--ref") + 1])
    finish()
if args[:2] == ["run", "view"]:
    state["polls"] += 1
    finish("in_progress " if state["polls"] == 1 else "completed " + state["conclusion"])
if args[:2] == ["pr", "merge"]:
    assert "--merge" in args and args[args.index("--match-head-commit") + 1] == state["head"], args
    if state["push_first"]:
        git("commit", "-q", "--allow-empty", "-m", "another change")
        git("push", "-q", "origin", "HEAD:main")
    if not state["mergeable"]:
        finish(code=1)
    if state["refusals"]:
        state["refusals"] -= 1
        finish(code=1)
    git("fetch", "-q", "origin")
    git("merge", "-q", "--no-ff", "-m", "Merge the version", "origin/changeset-release/main")
    git("push", "-q", "origin", "HEAD:main")
    finish()
raise SystemExit("unexpected: " + repr(args))
'''
class NextVersion(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="next-version-", ignore_cleanup_errors=True)
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        (self.root / "bin").mkdir()
        gh = self.root / "bin/gh"
        gh.write_text(GH, newline="\n")
        gh.chmod(0o755)
        self.env = {**os.environ, "PATH": str(self.root / "bin") + os.pathsep + os.environ["PATH"],
                    "GITHUB_REPOSITORY": "owner/repo", "GH_TOKEN": "synthetic-workflow-token", "GH_STATE": str(self.root / "state.json"),
                    "RELEASE_WAIT_SECONDS": "0", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
        for role in ("AUTHOR", "COMMITTER"):
            self.env.update({f"GIT_{role}_NAME": "test", f"GIT_{role}_EMAIL": "test@example.com"})
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", self.root / "origin"], check=True, env=self.env)
        self.work, self.other = self.root / "work", self.root / "other"
        self.git("clone", "-q", self.root / "origin", self.work, at=self.root)
        self.git("checkout", "-q", "-b", "main", check=False)
        (self.work / "scripts/release").mkdir(parents=True)
        for name in ("release-next-version.sh", "changesets-tag-release.sh"):
            (self.work / "scripts/release" / name).write_text((SCRIPTS / name).read_text(encoding="utf-8"),
                                                      encoding="utf-8", newline="\n")
        self.version("1.2.3")
        self.git("push", "-q", "origin", "main")
        self.git("clone", "-q", self.root / "origin", self.other, at=self.root)
    def git(self, *args, at=None, check=True):
        return subprocess.run(["git", *args], cwd=at or self.work, env=self.env, check=check,
                              capture_output=True, text=True).stdout.strip()
    def version(self, number):
        (self.work / "package.json").write_text('{\n  "version": "%s"\n}\n' % number, newline="\n")
        self.git("add", ".")
        self.git("commit", "-q", "-m", "version " + number)
    def release(self, number="1.2.4", **state):
        """Leave the checkout as `changesets/action` does, and run the script."""
        self.git("checkout", "-q", "-B", "changeset-release/main", "origin/main")
        self.version(number)
        self.git("push", "-q", "--force", "origin", "changeset-release/main")
        self.head = self.git("rev-parse", "HEAD")
        path = self.root / "state.json"
        path.write_text(json.dumps({"head": self.head, "other": str(self.other), "calls": [], "releases": [], "last_job": "",
                                    "checked": False, "conclusion": "success", "polls": 0, "mergeable": True,
                                    "push_first": False, "refusals": 0, "released": [], **state}))
        result = subprocess.run(["bash", "scripts/release/release-next-version.sh", "5"], cwd=self.work, env=self.env,
                                capture_output=True, text=True, timeout=60)
        self.said = result.stdout + result.stderr
        self.state = json.loads(path.read_text())
        return result.returncode
    def tags(self):
        return self.git("tag", at=self.root / "origin").split()
    def merged(self):
        return any(call[:2] == ["pr", "merge"] for call in self.state["calls"])
    def test_a_green_version_is_merged_tagged_and_released(self):
        self.assertEqual(self.release(), 0, self.said)
        self.assertEqual(self.state["released"], ["v1.2.4"], self.said)
        self.assertEqual(self.git("rev-parse", "v1.2.4^{}", at=self.root / "origin"), self.head)
    def test_the_tag_leaves_out_what_was_merged_during_the_checks(self):
        self.assertEqual(self.release(push_first=True), 0, self.said)
        origin = self.root / "origin"
        self.assertEqual(self.git("rev-parse", "v1.2.4^{}", at=origin), self.head)
        self.assertIn("another change", self.git("log", "--format=%s", "main", at=origin))
        self.assertNotIn("another change", self.git("log", "--format=%s", "v1.2.4", at=origin))
    def test_a_red_version_is_not_merged(self):
        self.assertNotEqual(self.release(conclusion="failure"), 0)
        self.assertFalse(self.merged())
        self.assertEqual(self.tags(), [])
    def test_a_running_release_comes_first(self):
        for last_job in ("", "queued"):
            with self.subTest(last_job=last_job):
                self.assertEqual(self.release(releases=["99"], last_job=last_job), 0, self.said)
                self.assertFalse(self.state["checked"] or self.merged())
    def test_the_end_of_a_release_starts_the_next_version(self):
        self.assertEqual(self.release(releases=["99"], last_job="in_progress"), 0, self.said)
        self.assertEqual(self.state["released"], ["v1.2.4"], self.said)
    def test_a_new_major_version_waits_for_a_person(self):
        self.assertEqual(self.release("2.0.0"), 0, self.said)
        self.assertEqual(self.state["calls"], [])
    def test_a_conflict_with_a_newer_main_is_left_to_the_next_run(self):
        self.assertEqual(self.release(mergeable=False, push_first=True), 0, self.said)
        self.assertEqual(self.tags(), [])
    def test_a_merge_waits_until_the_checks_count(self):
        self.assertEqual(self.release(refusals=2), 0, self.said)
        self.assertEqual(self.state["released"], ["v1.2.4"], self.said)
    def test_a_refused_merge_is_an_error(self):
        self.assertNotEqual(self.release(mergeable=False), 0)
        self.assertEqual(self.tags(), [])
if __name__ == "__main__":
    unittest.main()
