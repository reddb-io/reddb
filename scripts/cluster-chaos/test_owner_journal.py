import json
import tempfile
import unittest
from pathlib import Path

from owner_journal import Journal


class JournalTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.log = Journal(Path(temp.name) / "client.jsonl")

    def test_requires_a_success_and_rejects_wrong_contents(self):
        with self.assertRaises(AssertionError):
            self.log.check([])
        self.log.record(1, "one", "ack")
        self.log.record(2, "two", "ack")
        self.log.record(3, "three", "rejected")
        rows = [(2, "two"), (1, "one")]
        self.log.check(rows)
        for corrupt in (rows[:1], rows[:1] * 2, rows[:1] + [(1, "wrong")],
                        rows + [(3, "three")], rows + [(4, "four")]):
            with self.subTest(corrupt=corrupt), self.assertRaises(AssertionError):
                self.log.check(corrupt)

    def test_uncertain_can_resolve_either_way_but_all_copies_must_agree(self):
        self.log.record(1, "one", "ack")
        self.log.record(2, "two", "uncertain")
        self.log.record(3, "three", "uncertain")
        rows = [(1, "one"), (2, "two")]
        self.assertEqual(self.log.check(rows), {2: True, 3: False})
        for variant in (rows[:1], rows + [(3, "three")], rows + [(2, "two")]):
            with self.subTest(variant=variant), self.assertRaises(AssertionError):
                self.log.check(variant)

    def test_lost_response_and_retry_preserve_both_observations(self):
        self.log.record(1, "one", "uncertain")
        with self.assertRaises(AssertionError):
            self.log.record(1, "changed", "ack")
        self.log.record(1, "one", "ack")
        self.log.check([(1, "one")])
        with self.assertRaises(AssertionError):
            self.log.check([(1, "one")] * 2)
        events = [json.loads(line) for line in self.log.path.read_text().splitlines()]
        self.assertEqual([e["outcome"] for e in events], ["uncertain", "ack"])
        self.assertEqual(events[0]["op"], events[1]["op"])


if __name__ == "__main__":
    unittest.main()
