#!/usr/bin/env python3
"""A start cuts an unfinished write off the log and closes it with a mark. Then that mark gets a wrong bit.

  check-cut-mark.py --binary path/to/red [--rounds 20] [--damages 8] [--must-find]

The mark of the write that was cut keeps its old length. So the rows that are confirmed after the
cut can stand where that write would have been. If the closing mark can't be read any more, the
server has to refuse the start, or start with all of these rows. It must never drop them.
"""
import argparse, collections, importlib.util, json, pathlib, random, shutil, struct, sys, threading

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
spec.loader.exec_module(crash)
Options = collections.namedtuple("Options", "binary env preload")
MARK, BLOCK, HEADER = 33, 512, 8


def logs_of(folder):
    return [path for path in sorted(folder.rglob("*-uwal*")) if path.is_file()]


def marks_of(data):
    """(position, end) of each mark: type 7, its own position, zeros and length, transaction 0, no action."""
    found, at = [], data.find(b"\x07", HEADER)
    while 0 <= at <= len(data) - MARK:
        kind, term, content, tx, actions, _ = struct.unpack("<BQQQII", data[at:at + MARK])
        if term == at and tx == 0 and actions == 0 and content:
            found.append((at, at + (content & ((1 << 36) - 1))))
        at = data.find(b"\x07", at + 1)
    return found


def records_of(data, at, end):
    """The ends of the records of one write, or None if one is not a commit (type 7)."""
    ends, at = [], at + MARK
    while at < end:
        if data[at] != 7:
            return None
        to = at + 29
        for _ in range(struct.unpack_from("<I", data, at + 25)[0]):
            to += 4 + struct.unpack_from("<I", data, to)[0]
        at = to + 4
        ends.append(at)
    return ends if at == end else None


class Main:
    def __init__(self, o):
        self.o, self.rng = o, random.Random(o.seed)
        self.work = pathlib.Path(o.dir).resolve() / f"mark-{o.seed}"
        self.work.mkdir(parents=True)
        self.options = Options(str(pathlib.Path(o.binary).resolve()), [], None)

    def server(self, folder, name):
        server = crash.Server(self.options, self.work / f"unused-{name}", self.work, name)
        server.folder = folder
        folder.mkdir(exist_ok=True)
        return server

    @staticmethod
    def ids(line):
        return {int(id) for (id,) in crash.must(line, "SELECT id FROM t")}

    def round(self, number):
        rng, folder = self.rng, self.work / f"r{number}"
        server = self.server(folder, f"r{number}")
        server.launch()
        line = server.wait_ready()
        crash.must(line, "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT)")
        for id in range(1, 6):
            crash.must(line, f"INSERT INTO t (id, note) VALUES ({id}, 'first')")

        # Clients that commit at once share a write: one with two commits or more is needed.
        def large(client):
            own = crash.Pg(server.pg)
            for i in range(10):
                first = 1_000_000 + client * 10_000 + i * 100
                crash.must(own, "INSERT INTO t (id, note) VALUES " + ", ".join(f"({first + n}, '{'y' * 500}')" for n in range(40)))
        threads = [threading.Thread(target=large, args=(client,)) for client in range(24)]
        [t.start() for t in threads]; [t.join() for t in threads]
        server.end()

        # As if the power had gone inside of that write: its first commit is there, the rest is missing.
        waves, seen = [], collections.Counter()
        for path in logs_of(folder):
            data = path.read_bytes()
            for at, end in marks_of(data):
                ends = records_of(data, at, end) if end <= len(data) else None
                seen["unread" if ends is None else len(ends)] += 1
                if ends and len(ends) > 1 and ends[1] - ends[0] > 20 * BLOCK:
                    waves.append((at, end, ends, path))
        if not waves:
            sizes = {path.name: path.stat().st_size for path in logs_of(folder)}
            return [{"result": "no write with two large commits", "commits per write": dict(seen), "logs": sizes}]
        start, end, ends, path = rng.choice(waves)
        data = bytearray(path.read_bytes())
        cut = (ends[0] // BLOCK + 1) * BLOCK
        data[cut:] = bytes(len(data) - cut)
        path.write_bytes(data)

        server.launch()
        line = server.wait_ready()
        have = self.ids(line)
        if not have >= set(range(1, 6)):
            server.end()
            return [{"result": "wrong rows after the cut", "rows": len(have), "log": path.name}]
        want, lock = set(have), threading.Lock()

        def few(client):
            own = crash.Pg(server.pg)
            for i in range(3):
                id = 10_000 + client * 10 + i
                crash.must(own, f"INSERT INTO t (id, note) VALUES ({id}, 'later')")
                with lock:
                    want.add(id)
        threads = [threading.Thread(target=few, args=(client,)) for client in range(8)]
        [t.start() for t in threads]; [t.join() for t in threads]
        server.end()

        data = path.read_bytes()
        after = [mark for mark in marks_of(data) if mark[0] > start]
        shape = {"log": path.name, "large": [start, end], "commits": len(ends), "cut": ends[0], "after": after[:4], "marks": len(after)}
        if len(after) < 2 or after[-1][1] >= end:
            return [shape | {"result": "no row behind the cut in this log"}]
        if after[0] != (ends[0], ends[0] + MARK) or (start, end) not in marks_of(data):
            return [shape | {"result": "no closing mark behind the first commit"}]
        results = []
        for n in range(self.o.damages + 1):
            copy = self.work / f"r{number}-{n}"
            shutil.copytree(folder, copy, ignore_dangling_symlinks=True)
            what = "nothing"
            if n:
                place = after[0] if n % 4 else rng.choice(after[1:])
                byte, bit = rng.randrange(MARK), rng.randrange(8)
                damaged = bytearray(data)
                damaged[place[0] + byte] ^= 1 << bit
                (copy / path.relative_to(folder)).write_bytes(damaged)
                what = f"{'closing' if n % 4 else 'later'} mark, byte {byte}, bit {bit}"
            other = self.server(copy, f"r{number}-{n}")
            found = shape | {"round": number, "damage": what}
            try:
                other.launch()
                have = self.ids(other.wait_ready())
                missing = want - have
                found["result"] = "CONFIRMED ROWS LOST" if missing else "wrong rows" if have != want else "ok"
                found["why"] = f"{len(missing)} of {len(want)} missing"
            except RuntimeError as error:
                found |= {"result": "refused" if n else "REFUSED WITHOUT DAMAGE", "why": str(error)[-500:]}
            finally:
                other.end()
            results.append(found)
            shutil.rmtree(copy, ignore_errors=True)
        return results

    def run(self):
        tally = collections.Counter()
        for number in range(self.o.rounds):
            for found in self.round(number):
                kind = (found.get("damage", "").split(",")[0], found["result"])
                tally[kind] += 1
                if tally[kind] <= 3:
                    print(json.dumps(found)[:1200], flush=True)
            shutil.rmtree(self.work / f"r{number}", ignore_errors=True)
        print("RESULT:", {" | ".join(kind): count for kind, count in sorted(tally.items())}, f"seed {self.o.seed}", flush=True)
        lost = sum(count for (_, result), count in tally.items() if result == "CONFIRMED ROWS LOST")
        wrong = sum(count for (_, result), count in tally.items() if result in ("wrong rows", "wrong rows after the cut", "REFUSED WITHOUT DAMAGE"))
        tested = sum(count for (damage, _), count in tally.items() if damage == "closing mark")
        if tested < self.o.rounds:
            print("NOT ENOUGH: the closing mark was damaged only", tested, "times")
            return 1
        if self.o.must_find:
            print("found, as it must" if lost else "NOT AS EXPECTED: nothing found")
            return 0 if lost else 1
        return 1 if lost or wrong else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--dir", default="out")
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--damages", type=int, default=8)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--must-find", action="store_true")
    options = parser.parse_args()
    options.seed = options.seed if options.seed is not None else random.randrange(1 << 30)
    sys.exit(Main(options).run())
