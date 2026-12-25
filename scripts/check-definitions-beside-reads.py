#!/usr/bin/env python3
"""Does a server stand still when definitions change beside repeated reads?

  check-definitions-beside-reads.py --binary path/to/red [--turns 3] [--seconds 60]

No server is killed while it works. Readers repeat a few SELECTs, so that their answers are kept and used
again. Writers change definitions of other tables, one kind at a time. A server on which no statement ends
for 30 seconds is asked for its health, and the stacks of its threads are kept beside its log. The case
"nothing changes" is the control: there only the reads run.
"""
import argparse, collections, importlib.util, json, pathlib, random, shutil, sys, threading, time


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).with_name(file))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


base, trees = load("crash_safety", "check-crash-safety.py"), load("tree_kills", "check-tree-kills.py")

READERS, WRITERS, STILL = 8, 2, 30
READS = ("SELECT id, word FROM kept WHERE grp = 3", "SELECT COUNT(*) FROM kept", "SELECT * FROM kept ORDER BY id LIMIT 20",
         "SELECT grp, COUNT(*) FROM kept GROUP BY grp", "SELECT id FROM kept WHERE id = 7")
CHANGES = {
    "nothing changes": (),
    "CREATE TABLE": ("CREATE TABLE made{n} (id INTEGER PRIMARY KEY, word TEXT)",),
    "CREATE and DROP TABLE": ("CREATE TABLE made{n} (id INTEGER PRIMARY KEY, word TEXT)", "DROP TABLE made{n}"),
    "ALTER TABLE": ("ALTER TABLE other{w} ADD COLUMN c{n} INTEGER", "ALTER TABLE other{w} DROP COLUMN c{n}"),
    "rows and a new table": ("INSERT INTO other{w} (id) VALUES ({n})", "CREATE TABLE made{n} (id INTEGER PRIMARY KEY)",
                             "INSERT INTO made{n} (id) VALUES (1)"),
    # Half of these are about the table that is read.
    "CREATE and DROP INDEX": ("CREATE INDEX i{n} ON other{w} (id)", "CREATE INDEX k{n} ON kept (grp)", "DROP INDEX i{n} ON other{w}", "DROP INDEX k{n} ON kept"),
    "CREATE and DROP POLICY": ("CREATE POLICY p{n} ON other{w} FOR SELECT USING (id > 0)", "CREATE POLICY k{n} ON kept FOR SELECT USING (id >= 0)",
                               "DROP POLICY p{n} ON other{w}", "DROP POLICY k{n} ON kept"),
    "CREATE and DROP VIEW": ("CREATE VIEW v{n} AS SELECT id FROM other{w}", "CREATE VIEW k{n} AS SELECT id, word FROM kept WHERE grp = 3",
                             "DROP VIEW v{n}", "DROP VIEW k{n}"),
}


class Turn:
    def __init__(self, options, name, turn, work):
        self.o, self.name, self.stop = options, name, threading.Event()
        self.done, self.refused, self.faults = collections.Counter(), collections.Counter(), []
        slug = "".join(c if c.isalnum() else "-" for c in name) + f"-{turn}"
        self.folder, logs = work / f"db-{slug}", work / f"logs-{slug}"
        logs.mkdir(parents=True)
        self.server = base.Server(options, self.folder, logs, role=("--role", "primary") if options.primary else ())

    def client(self, what, number):
        rng, n = random.Random(f"{self.o.seed}/{self.name}/{what}/{number}"), number
        try:
            line = base.Pg(self.server.pg, timeout=600)
            while not self.stop.is_set():
                if what == "read":
                    texts = (rng.choice(READS),)
                else:
                    n += WRITERS
                    texts = [text.format(n=n, w=number) for text in CHANGES[self.name]]
                    time.sleep(rng.choice((0, 0.002, 0.02, 0.1)))
                for text in texts:
                    answer = line.run(text)
                    if answer.error:
                        self.refused[f"{text.split('(')[0][:40]}: {answer.error[:120]}"] += 1
                    else:
                        self.done[what] += 1
        except base.Lost as error:
            if not self.stop.is_set():
                self.faults.append(f"{what} {number}: {error}")

    def run(self):
        try:
            self.server.launch()
            line = self.server.wait_ready()
            base.must(line, "CREATE TABLE kept (id INTEGER PRIMARY KEY, grp INTEGER, word TEXT)")
            base.must(line, "INSERT INTO kept (id, grp, word) VALUES " + ", ".join(f"({i}, {i % 10}, 'w{i}')" for i in range(500)))
            for number in range(WRITERS):
                base.must(line, f"CREATE TABLE other{number} (id INTEGER PRIMARY KEY)")
            line.close()
            writers = WRITERS if CHANGES[self.name] else 0
            for what, count in (("read", READERS), ("change", writers)):
                for number in range(count):
                    threading.Thread(target=self.client, args=(what, number), daemon=True).start()
            started = moved = time.monotonic()
            seen = -1
            while time.monotonic() - started < self.o.seconds or time.monotonic() - moved > 2:
                time.sleep(0.5)
                now = sum(self.done.values()) + sum(self.refused.values())
                if now != seen:
                    seen, moved = now, time.monotonic()
                if self.server.process.poll() is not None:
                    return "ended by itself"
                if time.monotonic() - moved > STILL:
                    trees.Main.health((self.server,))
                    trees.Main.stacks(self.server)
                    still = sum(self.done.values()) + sum(self.refused.values()) == seen
                    return f"STANDS STILL after {moved - started:.0f} s" if still else f"stood still for more than {STILL} s, then went on"
            if self.faults:
                return "lost connections"
            if writers and not self.done["change"]:
                return "nothing was changed, so this says nothing"
            return "ok"
        finally:
            self.stop.set()
            self.server.end()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--turns", type=int, default=3, help="for each kind of change, each with a new server")
    parser.add_argument("--primary", action="store_true", help="the server is a primary without a replica")
    parser.add_argument("--only", action="append", choices=list(CHANGES), help="this kind of change; can be repeated")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[])
    options = parser.parse_args()
    options.preload, options.binary = None, str(pathlib.Path(options.binary).resolve())
    work = pathlib.Path(options.dir).resolve() / f"run-beside-{options.seed}"
    found, bad = collections.defaultdict(list), 0
    print(f"seed {options.seed}, {options.turns} turns of {options.seconds} s, {READERS} readers, {WRITERS} writers", flush=True)
    for turn in range(options.turns):
        for name in options.only or CHANGES:
            one = Turn(options, name, turn, work)
            result = one.run()
            bad += result != "ok"
            found[name].append(result)
            print(f"{name}, turn {turn + 1}: {result}; {one.done['read']} reads, {one.done['change']} changes, "
                  f"refused {dict(one.refused.most_common(3))}, {one.faults[:2]}", flush=True)
            shutil.rmtree(one.folder, ignore_errors=True)
    print(json.dumps(found, indent=1))
    (work / "result.json").write_text(json.dumps(found, indent=1), encoding="utf-8")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
