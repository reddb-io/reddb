import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / ".github/scripts/test_suite_report.py"


class TestSuiteReport(unittest.TestCase):
    def report(self, shards):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for shard, text in shards.items():
                if text is not None:
                    (root / f"test-results-{shard}").mkdir()
                    (root / f"test-results-{shard}" / "junit.xml").write_text(text)
            env = {**os.environ, "GITHUB_STEP_SUMMARY": str(root / "summary")}
            run = subprocess.run([sys.executable, SCRIPT, root, *shards], env=env,
                                 capture_output=True, text=True)
            return run.returncode, run.stdout, (root / "summary").read_text()

    def test_failing_tests_still_count_as_a_complete_run(self):
        code, out, summary = self.report({
            "unit": '<testsuites name="ci" tests="9" failures="0" errors="0"/>',
            "1": '<testsuites name="ci" tests="5" failures="2" errors="1"/>',
        })
        self.assertEqual(code, 0)
        self.assertIn("| 1 | 5 | 3 |", summary)
        self.assertNotIn("::error", out)

    def test_a_shard_without_results_is_named(self):
        for text in (None, "", "<testsuites", '<testsuites tests="0"/>'):
            with self.subTest(text=text):
                code, out, summary = self.report({
                    "unit": '<testsuites tests="9" failures="0" errors="0"/>', "3": text})
                self.assertEqual(code, 1)
                self.assertIn("| 3 | **did not run** | - |", summary)
                self.assertIn("::error title=Tests did not run::No results from: 3.", out)


if __name__ == "__main__":
    unittest.main()
