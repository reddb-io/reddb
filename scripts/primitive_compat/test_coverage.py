"""Negative controls for the per-file CI threshold."""

import contextlib
import io
import unittest

from check_coverage import SRC, SOURCES, check


class CoverageTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        self.files = [
            {
                "filename": str(SRC / name),
                "summary": {
                    metric: {"covered": 100, "count": 100}
                    for metric in ("lines", "regions", "functions")
                },
            }
            for name in SOURCES
        ]

    def test_one_file_cannot_hide_behind_a_high_average(self):
        for metric in ("lines", "regions"):
            with self.subTest(metric=metric):
                counts = self.files[0]["summary"][metric]
                counts.update(covered=98, count=100)
                check(self.files)
                counts.update(covered=97999, count=100000)
                with self.assertRaisesRegex(SystemExit, metric):
                    check(self.files)
                counts.update(covered=100, count=100)

    def test_missing_file_empty_counter_and_uncalled_function_fail(self):
        with self.assertRaisesRegex(SystemExit, "missing"):
            check(self.files[1:])
        counts = self.files[-1]["summary"]["functions"]
        for covered, total in [(0, 0), (99, 100)]:
            counts.update(covered=covered, count=total)
            with self.assertRaisesRegex(SystemExit, "functions"):
                check(self.files)


if __name__ == "__main__":
    unittest.main()
