#!/usr/bin/env python3
"""Does an index of an older version give right answers in this one, also after going back and forth?

  check-index-across-versions.py --old path/to/red-old --binary path/to/red [--way-back] [--folders 6] [--kills 4]

Two tables get the same rows by the same statements: one has indexes, the other none. The old program
makes and fills them, with rows that lack a value. Then the new program takes the same folder and is
killed at any moment, also while it checks the old index. Every question must have the same answer from
both tables. With --way-back the old program then writes to the folder again, rows without a value too,
and the new one takes over once more. The old program is known to miss rows without a value, so for it
only the questions count that its indexes can answer.
"""
import argparse
import collections
import importlib.util
import json
import pathlib
import random
import shutil
import sys
import time

spec = importlib.util.spec_from_file_location("crash_safety", pathlib.Path(__file__).with_name("check-crash-safety.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

INDEXES = {"i_n": "n", "i_t": "t", "i_an": "a, n", "i_num": "num", "i_tna": "t, n, a"}
# A condition with a value on one column with an index of its own: right in every version.
SAFE = [
    "SELECT COUNT(*) FROM {t}",
    "SELECT id FROM {t} WHERE n = 3", "SELECT id FROM {t} WHERE n > 5", "SELECT id FROM {t} WHERE n <= 2",
    "SELECT id FROM {t} WHERE n BETWEEN 2 AND 4", "SELECT id FROM {t} WHERE n IN (1, 7)",
    "SELECT id FROM {t} WHERE num = 17", "SELECT id FROM {t} WHERE num > 990", "SELECT COUNT(*) FROM {t} WHERE n > 5",
]
QUESTIONS = SAFE + [
    "SELECT id FROM {t} WHERE n IS NULL", "SELECT id FROM {t} WHERE n IS NOT NULL", "SELECT id FROM {t} WHERE n = 3 OR n IS NULL",
    "SELECT id FROM {t} WHERE t IS NULL", "SELECT id FROM {t} WHERE t = 'w4'", "SELECT id FROM {t} WHERE t >= 'w7'",
    "SELECT id FROM {t} WHERE a = 1", "SELECT id FROM {t} WHERE a >= 2", "SELECT id FROM {t} WHERE a = 1 AND n = 3",
    "SELECT id FROM {t} WHERE a = 1 AND n IS NULL", "SELECT id FROM {t} WHERE a = 1 AND n > 4", "SELECT id FROM {t} WHERE a IS NULL",
    "SELECT id FROM {t} WHERE t = 'w4' AND n IS NULL", "SELECT id FROM {t} WHERE t = 'w4' AND n = 2 AND a = 1",
    "SELECT COUNT(*) FROM {t} WHERE n IS NULL", "SELECT COUNT(*) FROM {t} WHERE a = 1",
    "SELECT MIN(n) FROM {t}", "SELECT MAX(n) FROM {t}", "SELECT n, COUNT(*) FROM {t} GROUP BY n",
]
# Compared with their order. Rows with the same value may come in any order, so only the value counts.
ORDERED = [
    "SELECT n FROM {t} ORDER BY n", "SELECT n FROM {t} ORDER BY n DESC", "SELECT n FROM {t} ORDER BY n LIMIT 25",
    "SELECT n FROM {t} ORDER BY n DESC LIMIT 25", "SELECT t FROM {t} ORDER BY t LIMIT 40", "SELECT a, n FROM {t} ORDER BY a, n",
    "SELECT n FROM {t} WHERE a = 1 ORDER BY n LIMIT 30", "SELECT num FROM {t} ORDER BY num DESC LIMIT 10",
]


class Folder:
    def __init__(self, options, number, work, rng):
        self.o, self.rng, self.number = options, rng, number
        logs = work / f"logs{number}"
        logs.mkdir(parents=True)
        self.server = base.Server(options, work / f"db{number}", logs)
        self.line, self.next = None, 0
        self.which, self.faults, self.asked = "", [], 0
        self.wrong = collections.Counter()

    def start(self, which):
        self.which = which
        self.server.options = argparse.Namespace(**{**vars(self.o), "binary": self.o.old if which == "old" else self.o.binary})
        self.server.launch()
        self.line = self.server.wait_ready()

    def both(self, sql):
        """The same statement on both tables."""
        errors = [self.line.run(sql.format(t=table)).error for table in ("plain", "indexed")]
        if any(errors):
            raise RuntimeError(f"{sql[:120]}: {errors}")

    def rows(self, count, missing):
        while count:
            shape = [c for c in ("n", "a", "t") if self.rng.random() >= missing]
            size, values = min(count, self.rng.choice((1, 20, 200))), []
            for _ in range(size):
                self.next += 1
                each = {"n": self.rng.randrange(10), "a": self.rng.randrange(4), "t": f"'w{self.rng.randrange(10)}'"}
                # A value can be missing in two ways: the column is left out, or it is NULL.
                values.append("(" + ", ".join([str(self.next), str(self.next % 1000)] + [
                    "NULL" if self.rng.random() < missing / 2 else str(each[c]) for c in shape]) + ")")
            self.both(f"INSERT INTO {{t}} ({', '.join(['id', 'num', *shape])}) VALUES {', '.join(values)}")
            count -= size

    def changes(self, count, by_condition):
        """By condition only in the new program: the old one misses rows then, and the tables would differ."""
        for _ in range(count):
            some, n = self.rng.randint(1, max(self.next, 1)), self.rng.randrange(10)
            by_id = [f"UPDATE {{t}} SET n = {n} WHERE id = {some}", f"UPDATE {{t}} SET t = 'w{n}' WHERE id = {some}",
                     f"DELETE FROM {{t}} WHERE id = {some}", f"UPDATE {{t}} SET n = NULL WHERE id = {some}",
                     f"UPDATE {{t}} SET a = NULL, t = NULL WHERE id = {some}"]
            wide = [f"UPDATE {{t}} SET n = {n} WHERE n IS NULL AND id < {some}",
                    f"DELETE FROM {{t}} WHERE a = 1 AND n IS NULL AND id < {some // 8}",
                    f"UPDATE {{t}} SET a = 2 WHERE a = 1 AND n = {n} AND id < {some}"]
            self.both(self.rng.choice(wide if by_condition and self.rng.random() < 0.2 else by_id))

    def ask(self, when):
        for question in QUESTIONS + ORDERED:
            one, two = (self.line.run(question.format(t=table)) for table in ("plain", "indexed"))
            self.asked += 1
            if one.error and two.error:
                continue          # An old version may not know the question.
            if one.error or two.error:
                here = f"an error on one side only: {one.error} / {two.error}"
            else:
                one, two = ([tuple(map(str, row)) for row in answer.rows] for answer in (one, two))
                if question in QUESTIONS:
                    one, two = sorted(one), sorted(two)
                if one == two:
                    continue
                here = f"{len(two)} rows, without an index {len(one)}"
            self.wrong[self.which] += 1
            if self.which == "new" or question in SAFE:
                self.faults.append(f"folder {self.number}, {self.which} program, {when}: {question}: {here}")

    def checkpoint(self):
        base.Http(self.server.http).post("/checkpoint", {})

    def run(self):
        o, rng = self.o, self.rng
        missing = rng.choice((0, 0.02, 0.3))
        self.start("old")
        for table in ("plain", "indexed"):
            base.must(self.line, f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, num INTEGER NOT NULL, n INTEGER, a INTEGER, t TEXT)")
        for name, columns in INDEXES.items():
            base.must(self.line, f"CREATE INDEX {name} ON indexed ({columns}) USING BTREE")
        self.rows(rng.choice((300, 3000, 8000)), missing)
        if missing:
            self.changes(60, False)
        if rng.random() < 0.7:
            self.checkpoint()
        self.rows(rng.choice((0, 50, 500)), missing)
        self.ask("at first")
        self.server.end()
        for way in range(3 if o.way_back else 1):
            for kill in range(o.kills):
                # The check of the old index begins at the start. Some kills come at once.
                self.start("new")
                time.sleep(rng.choice((0, 0.01, 0.05, 0.3, 2)))
                if rng.random() < 0.6:
                    self.ask(f"way {way}, start {kill}, before a write")
                    self.changes(25, True)
                    self.rows(rng.choice((1, 40, 400)), rng.choice((0, 0.3)))
                    self.ask(f"way {way}, start {kill}, after writes")
                    if rng.random() < 0.5:
                        self.checkpoint()
                        self.ask(f"way {way}, start {kill}, after a checkpoint")
                self.server.end()
            if o.way_back:
                self.start("old")
                self.ask(f"way {way}, again")
                self.changes(25, False)
                self.rows(rng.choice((5, 300)), 0.3)      # Rows for which the old program makes no entry.
                if rng.random() < 0.5:
                    self.checkpoint()
                self.ask(f"way {way}, again, after writes")
                self.server.end()
        self.start("new")
        time.sleep(3)
        self.ask("at the end")
        for name, columns in INDEXES.items():
            base.must(self.line, f"DROP INDEX {name} ON indexed")
            base.must(self.line, f"CREATE INDEX {name} ON indexed ({columns}) USING BTREE")
        self.ask("the indexes made again")
        print(f"folder {self.number}: {missing:.0%} without a value at first, {self.next} rows, {self.asked} questions, "
              f"wrong answers: {dict(self.wrong)}, faults: {len(self.faults)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--old", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--way-back", action="store_true")
    parser.add_argument("--folders", type=int, default=6)
    parser.add_argument("--kills", type=int, default=4, help="starts of the new program each time it has the folder")
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[])
    options = parser.parse_args()
    options.preload = None
    options.old, options.binary = (str(pathlib.Path(p).resolve()) for p in (options.old, options.binary))
    work = pathlib.Path(options.dir).resolve() / f"run-index-{options.seed}"
    print(f"seed {options.seed}", flush=True)
    faults, asked, wrong = [], 0, collections.Counter()
    for number in range(options.folders):
        folder = Folder(options, number, work, random.Random(f"{options.seed}/{number}"))
        try:
            folder.run()
        except (RuntimeError, base.Lost) as error:
            folder.faults.append(f"folder {number} stopped with the {folder.which} program: {error}; {folder.server.tail()}")
        finally:
            folder.server.end()
        for fault in folder.faults[:12]:
            print(f"  FAULT {fault[:700]}", flush=True)
        if not folder.faults:
            shutil.rmtree(folder.server.folder, ignore_errors=True)
        faults += folder.faults
        asked += folder.asked
        wrong.update(folder.wrong)
    print(json.dumps({"seed": options.seed, "folders": options.folders, "questions": asked, "wrong answers": dict(wrong), "faults": len(faults)}, indent=1))
    (work / "result.json").write_text(json.dumps(faults, indent=1), encoding="utf-8")
    if not wrong["old"]:
        print("The old program gave no wrong answer, so this run may not have reached the fault at all.")
    sys.exit(1 if faults else 0)


if __name__ == "__main__":
    main()
