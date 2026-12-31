"""Which files need a changeset, the tests, or a kill test."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / ".github/scripts"))
from pr_rules import KILL_TEST, main, needs, routes


def changed(*paths, status="M"):
    return [(status, path) for path in paths]


class PrRules(unittest.TestCase):
    def test_routes_match_the_work_in_a_change(self):
        for path, expected in [
            ("README.md", {"readme"}),
            ("drivers/js/README.md", {"readme"}),
            ("docs/guide.md", {"docs"}),
            ("packages/docs-site/src/app.ts", {"docs"}),
            ("packages/docs-site/search/engine.rs", {"docs", "compile", "primitives"}),
            ("tests/tooling/test_runner_policy.py", set()),
            ("tests/contracts/ci-contract.test.mjs", set()),
            (".github/workflows/ci.yml", set()),
            (".github/workflows/quick-checks.yml", {"primitives"}),
            ("tests/primitive_compat/fuzz_json.py", {"compile", "primitives"}),
            ("drivers/js/src/index.ts", {"compile", "primitives"}),
            ("some-new-input", {"compile", "primitives"}),
            ("tests/fixtures/conformance/topology/manifest.json", {"compile", "primitives", "tests"}),
            ("tests/system/test-old-folder.py", {"compile", "primitives"}),
            ("tests/grouped/sql_core.rs", {"compile", "primitives", "tests"}),
            ("crates/reddb-server/src/lib.rs", {"compile", "primitives", "tests"}),
            (".cargo/config.toml", {"compile", "primitives", "tests"}),
            (".github/workflows/tests.yml", {"compile", "primitives", "tests"}),
            (".github/scripts/integration_shard.py", {"compile", "primitives", "tests"}),
        ]:
            with self.subTest(path=path):
                self.assertEqual(routes(changed(path)), expected)

    def test_mixed_changes_and_deleted_code_keep_all_checks(self):
        changes = changed("docs/guide.md", "README.md") + changed("src/lib.rs", status="D")
        self.assertEqual(routes(changes), {"docs", "readme", "compile", "primitives", "tests"})

    def test_git_rename_and_unusual_names_keep_the_source_side(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.org",
                                *args], cwd=root, check=True, capture_output=True)
            git("init")
            (root / "src").mkdir()
            src = root / "src" / "café.rs"
            src.write_text("fn main() {}")
            git("add", ".")
            git("commit", "-m", "base")
            src.rename(root / "README.md")
            git("add", "-A")
            git("commit", "-m", "rename")
            output = root / "outputs"
            with patch.dict(os.environ, GIT_DIR=str(root / ".git"), GIT_WORK_TREE=str(root),
                            GITHUB_OUTPUT=str(output), GITHUB_EVENT_NAME="pull_request",
                            PR_AUTHOR="dependabot[bot]", VERSION_PR="false"):
                main("HEAD^", "HEAD")
            self.assertIn("tests=true", output.read_text().splitlines())
            self.assertIn("readme=true", output.read_text().splitlines())

    def test_event_routing_keeps_manual_and_uncertain_diffs_conservative(self):
        full = {"readme", "docs", "compile", "primitives"}
        for event, before, path, version, expected in [
            ("push", "parent", "README.md", "false", {"readme"}),
            ("push", "older", "README.md", "false", full),
            ("push", "parent", "src/lib.rs", "false", {"compile", "primitives"}),
            ("merge_group", "", "README.md", "false", full),
            ("workflow_dispatch", "", "README.md", "false", full),
            ("pull_request", "", "Cargo.toml", "true", {"compile", "primitives"}),
        ]:
            with self.subTest(event=event, path=path), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "outputs"
                with patch.dict(os.environ, GITHUB_EVENT_NAME=event, PUSH_BASE=before,
                                GITHUB_OUTPUT=str(output), PR_AUTHOR="dependabot[bot]", VERSION_PR=version), \
                     patch("pr_rules.git", side_effect=[f"M\0{path}\0", "parent"]):
                    main("HEAD^", "HEAD")
                flags = dict(line.split("=") for line in output.read_text().splitlines())
                self.assertEqual({key for key, value in flags.items() if value == "true"}, expected)

    def test_a_change_of_the_program_needs_a_changeset(self):
        for path in ["crates/reddb-server/src/runtime/impl_core.rs", "drivers/js/src/index.ts", "Cargo.lock",
                     "packages/mcp/index.js", "docker/Dockerfile.release", "Dockerfile", "install.sh", "charts/reddb/values.yaml"]:
            with self.subTest(path=path):
                self.assertEqual(needs(changed(path))[0], [path])
                self.assertEqual(needs(changed(path) + changed(".changeset/new-words.md", status="A"))[0], [])

    def test_docs_tests_and_workflows_need_none(self):
        for path in ["docs/pages/index.html", "README.md", "crates/reddb-server/README.md", ".github/workflows/ci.yml",
                     "scripts/bench/perf_gate.py", "tests/grouped/sql_core.rs", "crates/reddb-server/tests/grouped/sql_query/copy_from_file.rs",
                     "crates/reddb-server/benches/ai_batch_bench.rs", "crates/reddb-server/src/runtime/view_name_tests.rs",
                     "crates/reddb-server/src/storage/unified/store/checkpoint_reader_deferral_test.rs",
                     "drivers/js-client/test/params.test.mjs", "packages/docs-site/src/app.ts"]:
            with self.subTest(path=path):
                missing, _, kill = needs(changed(path))
                self.assertEqual((missing, kill), ([], False))

    def test_the_readme_of_the_changesets_is_none(self):
        self.assertTrue(needs(changed("src/lib.rs", ".changeset/README.md"))[0])

    def test_a_version_pull_request_takes_the_changesets_away(self):
        self.assertEqual(needs(changed("Cargo.toml", "Cargo.lock") + changed(".changeset/words.md", status="D"))[0], [])

    def test_rust_and_its_tests_run_the_tests(self):
        for path, run in [("crates/reddb-server/src/lib.rs", True), ("tests/grouped/sql_core.rs", True), ("Cargo.lock", True),
                          ("crates/reddb-server/tests/grouped/sql_query/copy_from_file.rs", True), (".config/nextest.toml", True),
                          (".github/workflows/tests.yml", True), ("crates/reddb-server/README.md", False),
                          ("drivers/js/src/index.ts", False), ("docs/pages/index.html", False), ("scripts/bench/perf_gate.py", False)]:
            with self.subTest(path=path):
                self.assertEqual("tests" in needs(changed(path))[1], run)

    def test_storage_log_recovery_and_replication_need_a_kill_test(self):
        for path in ["crates/reddb-file/src/embedded.rs", "crates/reddb-engine/src/storage/pager.rs",
                     "crates/reddb-server/src/storage/unified/store/commit.rs", "crates/reddb-server/src/storage/wal/writer.rs",
                     "crates/reddb-server/src/replication/logical.rs", "crates/reddb-server/src/cluster/live_coordinator.rs",
                     "crates/reddb-server/src/runtime/transactional_replication.rs",
                     "crates/reddb-server/src/runtime/impl_replica_loop.rs",
                     "crates/reddb-server/src/runtime/mvcc_maintenance.rs"]:
            with self.subTest(path=path):
                self.assertTrue(needs(changed(path))[2])
        for path in ["crates/reddb-server/src/storage/query/planner.rs", "crates/reddb-server/src/runtime/impl_search.rs",
                     "crates/reddb-server/src/server/handlers_metrics.rs", "drivers/js/src/index.ts"]:
            with self.subTest(path=path):
                self.assertFalse(needs(changed(path))[2])

    def test_a_new_kill_test_is_seen(self):
        self.assertTrue(KILL_TEST.search("+fn a_drop_survives_a_kill() {"))
        self.assertTrue(KILL_TEST.search("+    pub fn crash_during_a_copy() {"))
        self.assertFalse(KILL_TEST.search("-fn a_drop_survives_a_kill() {"))


if __name__ == "__main__":
    unittest.main()
