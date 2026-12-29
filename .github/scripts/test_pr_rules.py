"""Which files need a changeset, the tests, or a kill test."""
import unittest

from pr_rules import KILL_TEST, needs


def changed(*paths, status="M"):
    return [(status, path) for path in paths]


class PrRules(unittest.TestCase):
    def test_a_change_of_the_program_needs_a_changeset(self):
        for path in ["crates/reddb-server/src/runtime/impl_core.rs", "drivers/js/src/index.ts", "Cargo.lock",
                     "packages/mcp/index.js", "docker/Dockerfile.release", "Dockerfile", "install.sh", "charts/reddb/values.yaml"]:
            with self.subTest(path=path):
                self.assertEqual(needs(changed(path))[0], [path])
                self.assertEqual(needs(changed(path) + changed(".changeset/new-words.md", status="A"))[0], [])

    def test_docs_tests_and_workflows_need_none(self):
        for path in ["docs/pages/index.html", "README.md", "crates/reddb-server/README.md", ".github/workflows/ci.yml",
                     "scripts/perf_gate.py", "tests/grouped/sql_core.rs", "crates/reddb-server/tests/copy_from_file.rs",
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
                          ("crates/reddb-server/tests/copy_from_file.rs", True), (".config/nextest.toml", True),
                          (".github/workflows/tests.yml", True), ("crates/reddb-server/README.md", False),
                          ("drivers/js/src/index.ts", False), ("docs/pages/index.html", False), ("scripts/perf_gate.py", False)]:
            with self.subTest(path=path):
                self.assertEqual(needs(changed(path))[1], run)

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
