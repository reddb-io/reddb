"""Exercise the tag handoff without a network, registry or Rust build."""
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch
from zipfile import ZipFile
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
import release_artifacts as release
import release_time
class NativePackage(unittest.TestCase):
    def test_node_addon_uses_size_optimized_release_profile(self):
        manifest = ROOT / "drivers/node/Cargo.toml"
        profile = tomllib.loads(manifest.read_text(encoding="utf-8"))["profile"]["release"]
        self.assertEqual(profile["opt-level"], "z",
                         "Recheck the 95 MiB CLI + addon budget on every native platform before changing this profile")
class ReleaseTime(unittest.TestCase):
    def test_first_build_includes_failed_attempts_and_excludes_planning(self):
        jobs = [
            dict(name="Select platforms", conclusion="success", started_at="2026-12-29T09:00:00Z"),
            dict(name="Build linux-x86_64", conclusion="skipped", started_at=None),
            dict(name="Build windows-x86_64", conclusion="failure", started_at="2026-12-29T09:02:00Z"),
            dict(name="Build windows-x86_64", conclusion="success", started_at="2026-12-29T09:08:00Z"),
        ]
        self.assertEqual(release_time.elapsed(jobs, "2026-12-29T09:22:00Z"), 1200)
        self.assertEqual(release_time.elapsed(jobs, "2026-12-29T09:22:01Z"), 1201)
        with self.assertRaises(ValueError):
            release_time.elapsed(jobs[:2], "2026-12-29T09:22:00Z")
    def test_promoted_build_keeps_the_handoff_on_the_clock(self):
        source = [dict(name="Build Node addon windows-x86_64", conclusion="success",
                       started_at="2026-12-25T13:28:58Z"),
                  dict(name="Record native release artifacts for v1.62.29", conclusion="success",
                       started_at="2026-12-25T14:25:30Z")]
        publication = [dict(name="Build linux-x86_64", conclusion="success",
                            started_at="2026-12-25T15:10:07Z"),
                       dict(name="GitHub Release", conclusion="success", started_at="2026-12-25T15:25:00Z")]
        repo = {"full_name": "org/repo"}
        run = dict(path=".github/workflows/release.yml", status="completed", conclusion="success",
                   event="push", head_branch="v1.62.29", updated_at="2026-12-25T15:34:00Z", head_sha="a" * 40)
        build = dict(run, event="workflow_dispatch", run_attempt=1, repository=repo, head_repository=repo)
        with (patch.dict(os.environ, GITHUB_REPOSITORY="org/repo"),
              patch.object(release_time, "api", side_effect=[run, build]),
              patch.object(release_time, "jobs_for", side_effect=[publication, source]),
              patch.object(release_time, "selection", return_value=("123", "c" * 64)),
              patch("subprocess.check_output", return_value=run["head_sha"])):
            self.assertEqual(release_time.measure(456), 7502)
    def test_unsuccessful_release_never_counts_as_on_time(self):
        run = dict(path=".github/workflows/release.yml", status="completed",
                   event="push", head_branch="v1.2.3", conclusion="cancelled")
        with patch.object(release_time, "api", return_value=run), self.assertRaises(ValueError):
            release_time.measure(456)
class Promotion(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(directory.name)
        self.rows = [{"asset_name": "linux-x86_64-static", "cross": True},
                     {"asset_name": "windows-x86_64", "cross": False}]
        self.assets = [dict(name=name, id=i, digest="sha256:" + "a" * 64,
                            expired=False, size_in_bytes=100)
                       for i, name in enumerate(["linux-x86_64-static", "windows-x86_64",
                                                 "addon-windows-x86_64"], 1)]
        self.env = dict(GITHUB_REPOSITORY="org/repo", GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="1",
                        GITHUB_REF="refs/tags/v1.2.3", GITHUB_SHA="b" * 40, VERSION="1.2.3",
                        MATRIX=json.dumps({"include": self.rows}), GITHUB_STEP_SUMMARY="summary",
                        GITHUB_OUTPUT="outputs")
        self.run_info = dict(repository={"full_name": "org/repo"}, head_repository={"full_name": "org/repo"},
                             path=".github/workflows/release.yml", head_sha=self.env["GITHUB_SHA"],
                             status="completed", conclusion="success", event="workflow_dispatch", run_attempt=1)
        self.job = dict(name="Record native release artifacts for v1.2.3", conclusion="success")
        responses = {"runs/123": self.run_info, "runs/123/jobs?per_page=100": {"jobs": [self.job]},
                     "runs/123/artifacts?per_page=100": {"artifacts": self.assets}}
        env = patch.dict(os.environ, self.env)
        env.start()
        self.addCleanup(env.stop)
        api = patch.object(release, "api", side_effect=responses.__getitem__)
        api.start()
        self.addCleanup(api.stop)
        Path("package.json").write_text('{"version":"1.2.3"}')
        release.main("record")
        self.trailer = Path("summary").read_text().splitlines()[-1].strip()
    def plan(self, body=None):
        with patch.object(subprocess, "check_output", return_value=body or "tag\n" + self.trailer):
            release.main("plan")
    def test_roundtrip(self):
        self.assets.reverse()
        self.plan()
        archives = json.loads(Path("outputs").read_text().removeprefix("archives="))
        self.assertEqual(archives["addon-windows-x86_64"]["id"], 3)
        self.assertEqual(len(archives), 3)
    def test_ordinary_tags_build_from_source(self):
        self.plan("commit\n" + self.trailer)
        self.plan("tag\nRelease v1.2.3")
        self.assertFalse(Path("outputs").exists())
    def test_incomplete_optional_platform_does_not_offer_promotion(self):
        Path("summary").unlink()
        self.rows[1]["optional"] = True
        self.assets.pop()
        with patch.dict(os.environ, MATRIX=json.dumps({"include": self.rows})):
            release.main("record")
        self.assertFalse(Path("summary").exists())
    def test_bad_selection_cannot_fall_back(self):
        for marker in ("RedDB-Build: bad", self.trailer + "\n" + self.trailer, self.trailer.swapcase()):
            with self.assertRaises(ValueError):
                self.plan("tag\n" + marker)
    def test_wrong_run_or_failed_qualification(self):
        for key, value in dict(event="push", status="in_progress", conclusion="failure",
                               head_sha="c" * 40, run_attempt=2, path="other.yml",
                               head_repository={"full_name": "other/fork"}).items():
            with self.subTest(key=key), patch.dict(self.run_info, {key: value}), self.assertRaises(ValueError):
                self.plan()
        for update in ({"name": "Record native release artifacts for v1.2.4"}, {"conclusion": "skipped"}):
            with patch.dict(self.job, update), self.assertRaises(ValueError):
                self.plan()
    def test_stale_matrix_or_changed_archives(self):
        with patch.dict(os.environ, MATRIX=json.dumps({"include": self.rows[:1]})), self.assertRaises(ValueError):
            self.plan()
        for update in ({"expired": True}, {"id": 5}, {"size_in_bytes": 0}, {"digest": "sha256:" + "e" * 64}):
            with patch.dict(self.assets[0], update), self.assertRaises(ValueError):
                self.plan()
        self.assets.append(self.assets[0])
        with self.assertRaises(ValueError):
            self.plan()
        self.assets.clear()
        with self.assertRaises(ValueError):
            self.plan()
    def test_restore_only_exact_files_after_hash_check(self):
        name = "addon-windows-x86_64"
        module = "reddb-node-windows-x86_64.node"
        for extra, tamper in [(True, False), (False, True), (False, False)]:
            data = io.BytesIO()
            with ZipFile(data, "w") as z:
                z.writestr(module, b"module")
                z.writestr(module + ".sha256", b"sidecar")
                if extra:
                    z.writestr("../extra", b"unexpected")
            raw = data.getvalue()
            archive = dict(id=3, digest="sha256:" + hashlib.sha256(raw).hexdigest())
            def download(args, stdout, check):
                self.assertEqual(args[-1], "repos/org/repo/actions/artifacts/3/zip")
                stdout.write(raw + b"changed" if tamper else raw)
            with patch.object(subprocess, "run", side_effect=download):
                if extra or tamper:
                    with self.assertRaises(ValueError):
                        release.restore(name, archive)
                    self.assertFalse(Path(module).exists())
                else:
                    release.restore(name, archive)
                    self.assertEqual(Path(module).read_bytes(), b"module")
if __name__ == "__main__":
    unittest.main()
