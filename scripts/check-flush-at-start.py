"""B-921: does a new process flush what an earlier one wrote but hadn't flushed?

Linux only, root through sudo. The disk is the one of check-crash-safety.py: a power
cut throws away everything that wasn't forced to it, and the kernel writes nothing by itself.

log      A large INSERT is killed after its write to the log and before the flush.
         (flush-kill.so does that at exactly this moment. The real moment is short.)
         Start, some confirmed rows, power cut, start. Every confirmed row must be there.
replica  The replica is off. Confirmed rows, a kill, start, some confirmed rows,
         power cut, start. Then the replica comes back and must get the same rows.
         Nothing is injected here.

Every round runs three ways: `as it is`; `flushed`, where this script flushes the
files after the first start, as the repair would; `no start`, where the power goes right
after the kill. Only the first one may fail, or the check itself is wrong.
"""
import argparse, collections, importlib.util, json, os, pathlib, random, signal, sys, time

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
sys.modules["crash"] = crash
spec.loader.exec_module(crash)
must, Lost = crash.must, crash.Lost
Options = collections.namedtuple("Options", "binary env preload")


def logs_of(folder):
    """The log of the storage file, all lanes, and the two files of the replication log."""
    return [p for p in sorted(folder.rglob("*")) if p.is_file()
            and ("uwal" in p.name or p.name.endswith((".redwal", "logical.wal")))]


def sizes(folder):
    return {str(p.relative_to(folder)): p.stat().st_size for p in logs_of(folder)}


def flush(folder):
    began = time.monotonic()
    for path in logs_of(folder):
        with open(path, "rb") as file:
            os.fsync(file.fileno())
    return round(time.monotonic() - began, 3)


def ids(line, table="item"):
    return {int(row[0]) for row in must(line, f"SELECT id FROM {table}")}


def few(numbers):
    numbers = sorted(numbers)
    return f"{len(numbers)} {numbers[:3]}...{numbers[-2:]}" if len(numbers) > 5 else f"{len(numbers)} {numbers}"


class Check:
    def __init__(self, options):
        self.o, self.rng = options, random.Random(options.seed)
        self.work = pathlib.Path(options.dir).resolve() / f"run-{options.case}"
        self.work.mkdir(parents=True)
        self.trigger = self.work / "trigger"
        self.disk = crash.Disk(self.work, False, self.rng)

    def start(self, server):
        began = time.monotonic()
        server.launch()
        line = server.wait_ready()
        return line, round(time.monotonic() - began, 3)

    def insert(self, line, first, count, confirmed):
        for i in range(first, first + count):
            must(line, f"INSERT INTO item (id, note) VALUES ({i}, 'n{i}')")
            confirmed.add(i)

    def log(self, way, number, rows, after):
        o, found = self.o, {}
        logs = self.work / f"logs{number}"
        logs.mkdir()
        server = crash.Server(Options(o.binary, [f"FLUSH_TRIGGER={self.trigger}"], o.preload),
                              self.disk.folder / f"db{number}", logs)
        confirmed = set()
        try:
            line, _ = self.start(server)
            must(line, "CREATE TABLE item (id INTEGER PRIMARY KEY, note TEXT NOT NULL)")
            self.insert(line, 1, 20, confirmed)
            bulk = range(1_000_000, 1_000_000 + rows)
            must(line, "CREATE TABLE source (id INTEGER NOT NULL, note TEXT NOT NULL)")
            for at in range(0, rows, 500):
                must(line, "INSERT INTO source (id, note) VALUES " + ", ".join(f"({i}, '{'x' * 1000}')" for i in bulk[at:at + 500]))
            crash.Http(server.http).post("/checkpoint", {})
            self.insert(line, 21, 5, confirmed)
            found["before"] = sizes(server.folder)
            self.trigger.write_text("uwal")
            try:
                answer = crash.Pg(server.pg, timeout=600).run("INSERT INTO item (id, note) SELECT id, note FROM source")
                raise RuntimeError(f"the large INSERT wasn't killed: {answer.error or answer.tag}")
            except Lost:
                if server.process.poll() is None:
                    time.sleep(1)
                if server.process.poll() is None:
                    raise RuntimeError(f"the connection ended, the server didn't: {server.tail()}")
            found["ended with"], found["after the kill"] = server.process.returncode, sizes(server.folder)
            if self.trigger.exists():
                raise RuntimeError("ended without the trigger")
            if way != "no start":
                line, found["start, s"] = self.start(server)
                found["large rows after the kill"] = len(ids(line) & set(bulk))
                if way == "flushed":
                    found["flush after the start, s"] = flush(server.folder)
                self.insert(line, 100, after, confirmed)
                server.end()
                found["at the power cut"] = sizes(server.folder)
            self.disk.cut()
            found["after the power cut"] = sizes(server.folder)
            try:
                line, found["last start, s"] = self.start(server)
            except RuntimeError as error:
                found["result"] = f"REFUSES TO START: {str(error)[-900:]}"
                return found
            have = ids(line)
            missing, large = confirmed - have, len(have & set(bulk))
            found["large rows at the end"] = large
            found["result"] = "ok" if not missing and large in (0, rows) else \
                f"LOST: {few(missing)} of {len(confirmed)} confirmed rows, {large} of {rows} large rows"
        finally:
            self.trigger.unlink(missing_ok=True)
            server.end()
        return found

    def replica(self, way, number, before, after):
        o, found = self.o, {}
        logs = self.work / f"logs{number}"
        logs.mkdir()
        options = Options(o.binary, [], None)
        primary = crash.Server(options, self.disk.folder / f"db{number}", logs, "primary", ("--role", "primary"))
        replica = crash.Server(options, self.work / f"replica{number}", logs, "replica",
                               ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{primary.grpc}"))
        confirmed = set()

        def follow(newest):
            other, began, last = None, time.monotonic(), "no answer"
            while time.monotonic() - began < 90:
                try:
                    other = other or crash.Pg(replica.pg)
                    answer = other.run("SELECT id FROM item")
                    last = answer.error or f"{len(answer.rows)} rows"
                    if not answer.error and newest in {int(row[0]) for row in answer.rows}:
                        return ids(other), round(time.monotonic() - began, 3)
                except Lost as error:
                    other, last = None, str(error)
                    if replica.process.poll() is not None:
                        raise RuntimeError(f"the replica ended: {replica.tail()}")
                time.sleep(0.05)
            raise RuntimeError(f"the newest row isn't on the replica after 90 s: {last}; {replica.tail()}")

        try:
            line, _ = self.start(primary)
            must(line, "CREATE TABLE item (id INTEGER PRIMARY KEY, note TEXT NOT NULL)")
            self.insert(line, 1, 10, confirmed)
            replica.launch()
            replica.wait_ready().close()
            follow(10)
            replica.end(signal.SIGTERM)
            self.insert(line, 100, before, confirmed)
            primary.end()
            found["after the kill"] = sizes(primary.folder)
            if way != "no start":
                line, _ = self.start(primary)
                if way == "flushed":
                    found["flush after the start, s"] = flush(primary.folder)
                self.insert(line, 100_000, after, confirmed)
                primary.end()
                found["at the power cut"] = sizes(primary.folder)
            self.disk.cut()
            found["after the power cut"] = sizes(primary.folder)
            try:
                line, _ = self.start(primary)
            except RuntimeError as error:
                found["result"] = f"REFUSES TO START: {str(error)[-900:]}"
                return found
            missing = confirmed - ids(line)
            replica.launch()
            replica.wait_ready().close()
            self.insert(line, 900_000, 1, confirmed)
            try:
                there, found["caught up, s"] = follow(900_000)
            except RuntimeError as error:
                found["result"] = f"REPLICA BEHIND: {str(error)[-900:]}"
                return found
            here = ids(line)
            # It may still copy: look again before anything is called lost.
            if here != there:
                time.sleep(10)
                there, _ = follow(900_000)
            found["result"] = "ok" if not missing and here == there else \
                f"DIFFERENT: primary lost {few(missing)}; only on the primary {few(here - there)}, only on the replica {few(there - here)}"
        finally:
            primary.end()
            replica.end()
        return found

    def run(self):
        plan, bad, number = [], collections.Counter(), 0
        ways = ("as it is", "flushed", "no start")
        if self.o.case == "log":
            for rows, after in ((3_000, 1), (3_000, 20), (20_000, 5)) * self.o.repeat:
                plan += [(way, rows, after) for way in ways]
            plan += [("flushed", self.o.large, 5)] * 4
        else:
            for before, after in ((5, 1), (40, 5), (300, 30)) * self.o.repeat:
                plan += [(way, before, after) for way in ways]
        try:
            for way, one, two in plan:
                try:
                    found = getattr(self, self.o.case)(way, number, one, two)
                except (RuntimeError, Lost) as error:
                    found = {"result": f"HARNESS: {str(error)[-900:]}"}
                bad[way, found["result"].split(":")[0]] += 1
                print(json.dumps({"way": way, "rows": one, "then": two, **found}), flush=True)
                number += 1
        finally:
            self.disk.close()
        print("\nway, result, rounds")
        for (way, result), count in sorted(bad.items()):
            print(f"{way}: {result}: {count}")
        if any(result == "HARNESS" or way != "as it is" and result != "ok" for way, result in bad):
            sys.exit("the check itself failed: a control isn't ok")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--preload", required=True, help="flush-kill.so")
    parser.add_argument("--case", choices=["log", "replica"], required=True)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--large", type=int, default=200_000, help="rows of 1 KB, to time the flush; one statement above 256 MB stops the start (B-904)")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--dir", default="flush-at-start")
    options = parser.parse_args()
    options.binary = str(pathlib.Path(options.binary).resolve())
    Check(options).run()
