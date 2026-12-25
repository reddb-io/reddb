#!/usr/bin/env python3
"""Kill a primary whose files for the replicas miss confirmed changes, start it again and compare it with its replicas.

  check-replica-files.py --binary path/to/red [--minutes 10] [--enough 20] [--no-minimum]

The clients and the comparison are those of `check-replica-kinds.py`. New here:
  - after the kill and before the start, the files that replicas read (`*.redwal`) are searched for the
    words that the primary has confirmed. A round counts only if at least one of them is missing there;
  - in half of the rounds the replica was up to date and stopped before the clients wrote;
  - after each round that counts, a new replica copies the primary too, and gets one more row;
  - no word is in two rows.
With `--preload slow-files.so`, writes to these files wait up to 300 ms, as on a slow disk. Without it the
files are almost never behind at the kill (1 round of 247 on 25 December).
"""
import argparse
import collections
import importlib.util
import json
import pathlib
import random
import re
import shutil
import signal
import sys
import time

spec = importlib.util.spec_from_file_location("replica_kinds", pathlib.Path(__file__).with_name("check-replica-kinds.py"))
kinds = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kinds)
base = kinds.base

PLAIN = re.compile(rb"zz[a-z]+_\d+_\d+zz")
HEX = re.compile(rb"7a7a(?:[67][0-9a-f])+5f(?:3[0-9])+5f(?:3[0-9])+7a7a")
# Sketches may be one change behind until the next checkpoint, by design.
KINDS = [kind for kind in kinds.Client.KINDS if kind not in ("sketch", "hll", "filter")]
plain_send = kinds.Client.send


def send(self, kind, sql, new=(), *more, **named):
    answer = plain_send(self, kind, sql, new, *more, **named)
    if answer:
        now = time.monotonic()
        self.s.times.update((word, now) for word in new)
    return answer


kinds.Client.send = send


class Main(kinds.Main):
    def __init__(self, options):
        super().__init__(options)
        self.counted, self.rounds, self.missed = 0, [], collections.Counter()

    def words_in_files(self, folder):
        found, size = set(), 0
        for path in folder.rglob("*.redwal"):
            data = path.read_bytes()
            size += len(data)
            found.update(word.decode() for word in PLAIN.findall(data))
            found.update(bytes.fromhex(word.decode()).decode() for word in HEX.findall(data))
        return found, size

    def behind(self, folder, states, killed):
        """The words that were confirmed in this round and are not in the files."""
        found, size = self.words_in_files(folder)
        times = {word: at for state in states for word, at in state.times.items()}
        if not size:
            self.problem("harness", "the primary has no file for its replicas")
        there = [word for word in times if word in found]
        if not there:
            return [], 0, len(times), size
        first = min(times[word] for word in there)
        readable = {kinds.WORD.match(word)[1] for word in found}
        missing = [word for word, at in times.items()
                   if word not in found and at > first and kinds.WORD.match(word)[1] in readable]
        return missing, max((killed - times[word] for word in missing), default=0), len(times), size

    def twice(self, port):
        for name, rows in self.read(port).items():
            if name in ("k_view", "k_config"):
                continue
            seen = collections.Counter(word for row in rows for word in {match[0] for match in kinds.WORD.finditer(row)})
            double = [word for word, count in seen.items() if count > 1]
            if double:
                self.problem("stored twice", f"{name}: {len(double)} words, {double[:5]}")

    def database(self, number, kills):
        o, folder, logs = self.o, self.work / f"db{number}", self.work / f"logs{number}"
        logs.mkdir()
        server = base.Server(o, folder / "primary", logs, "primary", ("--role", "primary"))
        role = ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}")
        replica = base.Server(o, folder / "replica", logs, "replica", role)
        states, known, before, self.marker = [kinds.State(c) for c in range(o.clients)], set(), len(self.problems), 0
        new = None
        try:
            server.launch()
            server.wait_ready().close()
            line = kinds.Line(server.http)
            for sql in kinds.SETUP:
                line.must(sql)
            line.close()
            replica.launch()
            replica.wait_ready().close()
            self.compare(server, replica, states, known)
            for _ in range(kills):
                if time.monotonic() > self.until:
                    return
                self.round += 1
                stopped = self.rng.random() < 0.5
                if stopped:
                    replica.end(signal.SIGTERM)
                for state in states:
                    state.times = {}
                clients, stop = self.load(server, states, self.rng.uniform(0.2, 1.5))
                if server.process.poll() is not None:
                    self.problem("ended by itself", f"the primary, with {server.process.returncode}: {server.tail()}")
                killed = time.monotonic()
                server.end()
                self.kills["replica stopped before" if stopped else "replica running"] += 1
                stop.set()
                for client in clients:
                    client.join(90)
                    if client.is_alive():
                        raise RuntimeError("a client still waits 90 s after the kill")
                    self.done.update(client.done)
                    self.refused.update(client.refused)
                    for fault in client.faults:
                        self.problem("harness", fault)
                missing, age, confirmed, size = self.behind(server.folder, states, killed)
                counts = bool(missing)
                refreshes = sum(1 for client in clients if (client.doubt or {}).get("kind") == "refresh")
                self.counted += counts
                self.missed.update(kinds.WORD.match(word)[1] for word in missing)
                server.launch()
                server.wait_ready().close()
                self.settle(server.http, self.read(server.http), clients)
                if stopped:
                    replica.launch()
                    replica.wait_ready().close()
                found = len(self.problems)
                self.compare(server, replica, states, known)
                if len(self.problems) > found:
                    print(f"round {self.round}: {refreshes} REFRESH without an answer at the kill", flush=True)
                self.twice(server.http)
                if counts:
                    new = base.Server(o, folder / f"new{self.round}", logs, f"new{self.round}", role)
                    new.launch()
                    new.wait_ready().close()
                    self.compare(server, new, states, set(known))
                    self.compare(server, replica, states, known)
                    new.end()
                    shutil.rmtree(new.folder, ignore_errors=True)
                self.rounds.append({"round": self.round, "confirmed": confirmed, "not in the files": len(missing), "bytes": size})
                print(f"round {self.round}: {confirmed} words confirmed, {len(missing)} of them not in the files ({size} bytes), "
                      f"the oldest {age * 1000:.0f} ms before the kill; replica {'stopped' if stopped else 'running'}, "
                      f"{self.counted} rounds count, {len(self.problems)} problems", flush=True)
                if len(self.problems) > 100:
                    raise RuntimeError("too many problems, stopping")
        except (RuntimeError, base.Lost) as error:
            self.problem("stopped", str(error))
        finally:
            for one in (server, replica, new):
                if one:
                    one.end()
            if len(self.problems) == before:
                shutil.rmtree(folder, ignore_errors=True)

    def run(self):
        o, number, started = self.o, 0, time.monotonic()
        self.until = started + o.minutes * 60
        while time.monotonic() < self.until and len(self.problems) <= 100:
            self.database(number, 12)
            number += 1
        if self.counted < o.enough and not o.no_minimum:
            self.problem("too few", f"only {self.counted} rounds had a confirmed change that was not in the files")
        result = {"seed": o.seed, "clients": o.clients, "kills": dict(self.kills), "rounds that count": self.counted,
                  "not in the files, by kind": dict(self.missed.most_common()), "confirmed": dict(self.done.most_common()),
                  "refused": dict(self.refused.most_common(20)), "differences on a replica": dict(self.missing.most_common()),
                  "problems": dict(collections.Counter(p["kind"] for p in self.problems))}
        print(json.dumps(result, indent=1, ensure_ascii=False))
        (self.work / "result.json").write_text(
            json.dumps({**result, "rounds": self.rounds, "all problems": self.problems}, indent=1, ensure_ascii=False), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--enough", type=int, default=20)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--no-minimum", action="store_true", help="for a version that writes the files before it answers")
    parser.add_argument("--preload", help="a library for the primary and the replicas")
    parser.add_argument("--without", action="append", default=[], help="leave out this kind of write; can be repeated")
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[], help="NAME=value for the server")
    options = parser.parse_args()
    options.only, options.kills, options.must_find = [kind for kind in KINDS if kind not in options.without], 0, False
    options.binary = str(pathlib.Path(options.binary).resolve())
    check = Main(options)
    check.run()
    sys.exit(1 if check.problems else 0)


if __name__ == "__main__":
    main()
