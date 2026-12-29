import json
import time
from collections import Counter


class Journal:
    def __init__(self, path):
        self.path = path
        self.operations = {}
        self.observed = {}

    def event(self, stage, **fields):
        entry = dict(time_ns=time.monotonic_ns(), stage=stage, **fields)
        with self.path.open("a", encoding="utf-8") as output:
            print(json.dumps(entry), file=output)

    def record(self, key, value, outcome, **details):
        if outcome not in ("ack", "rejected", "uncertain"):
            raise ValueError(outcome)
        previous = self.operations.get(key)
        if previous and previous != (value, "uncertain"):
            raise AssertionError(("unexpected replay", key, previous, value))
        self.event("write", op=f"insert-{key}", key=key, value=value, outcome=outcome, **details)
        self.operations[key] = (value, outcome)

    def check(self, rows):
        actual = Counter(rows)
        expected = Counter((k, v) for k, (v, status) in self.operations.items() if status == "ack")
        if not expected:
            raise AssertionError("no acknowledged writes")
        possible = expected.copy()
        possible.update((k, v) for k, (v, status) in self.operations.items() if status == "uncertain")
        if expected - actual or actual - possible:
            raise AssertionError(dict(missing=list((expected - actual).elements()),
                                      unexpected=list((actual - possible).elements())))
        for key, (value, status) in self.operations.items():
            if status == "uncertain":
                present = bool(actual[key, value])
                if self.observed.setdefault(key, present) != present:
                    raise AssertionError(("copies disagree on uncertain write", key))
        return self.observed.copy()
