from pathlib import Path
import sys
from threading import Event
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import ServerError, discover_scenarios, select_scenarios
from scenarios.workload_rejoin import SEED_ROWS, compare_rows, live_writes, payload


def row(key):
    return dict(id=key, grp=key % 100, payload=payload(key))


class BlankRejoinTest(unittest.TestCase):
    def test_explicit_only_in_ci(self):
        suite = select_scenarios(discover_scenarios(), suites=["rejoin"])
        self.assertEqual([s.name for s in suite], ["rejoin.delayed_blank", "rejoin.rapid_blank"])
        self.assertFalse(select_scenarios(suite, ci_only=True))

    def test_matching_rows_in_any_order(self):
        self.assertTrue(compare_rows([row(2), row(1)], 2, 2)["ok"])

    def test_duplicate_hides_missing_row_in_count(self):
        report = compare_rows([row(1), row(1), row(3)], 3, 3)
        self.assertFalse(report["ok"])
        self.assertEqual(report["duplicates"], 1)
        self.assertEqual(report["sample_missing"], [2])

    def test_correct_ids_with_wrong_values(self):
        for column, value in (("grp", 2), ("payload", payload(2))):
            with self.subTest(column=column):
                report = compare_rows([{**row(1), column: value}, row(2)], 2, 2)
                self.assertEqual(report["changed"], 1)
                self.assertFalse(report["ok"])

    def test_rows_outside_scanned_ids(self):
        self.assertFalse(compare_rows([row(1)], 1, 2)["ok"])
        self.assertFalse(compare_rows([row(1), row(0)], 1, 1)["ok"])

    def test_deterministic_write_error_preserves_last_ack_for_disk_audit(self):
        cluster = Mock(table="bulk_3b")
        cluster.sql.side_effect = [
            {"affected_rows": 1},
            ServerError("n", 400, {"error": "no primary key"}),
        ]
        last, error = live_writes(cluster, ("n",), Event(), Event(), Event())
        self.assertEqual(last, SEED_ROWS + 1)
        self.assertIn("no primary key", error)
        self.assertEqual(cluster.sql.call_count, 2)

    def test_range_move_retries_the_same_key(self):
        cluster = Mock(table="bulk_3b")
        cluster.sql.side_effect = [
            ServerError("n", 400, {"error": "expected range 9 not found in collection"}),
            {"affected_rows": 1},
        ]
        returned = Event()
        returned.set()
        last, error = live_writes(cluster, ("n",), Event(), returned, Event())
        self.assertEqual((last, error), (SEED_ROWS + 1, None))
        self.assertEqual(cluster.sql.call_args_list[0], cluster.sql.call_args_list[1])

    def test_zero_affected_rows_cannot_ack_a_fresh_id(self):
        cluster = Mock(table="bulk_3b")
        cluster.journal.operations = {}
        cluster.sql.return_value = {"affected_rows": 0}
        with self.assertRaisesRegex(AssertionError, "unexpected live write result"):
            live_writes(cluster, ("n",), Event(), Event(), Event())


if __name__ == "__main__":
    unittest.main()
