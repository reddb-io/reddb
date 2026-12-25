"""Loopback, made-up data. A primary with a replica; clients create tables and insert at the same time (no reads, no kills).
What does the client get, what does the primary hold in the end, and what does the replica hold? Then both start again.
usage: new_tables_beside_inserts.py <red> <scratch folder> [seconds] [writers]"""
import collections
import importlib.util
import pathlib
import random
import signal
import sys
import tempfile
import threading
import time
import types

signal.SIGKILL = getattr(signal, "SIGKILL", signal.SIGTERM)  # Windows
SCRIPTS = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("crash_safety", SCRIPTS / "check-crash-safety.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

red, scratch = sys.argv[1:3]
seconds, writers = int((sys.argv[3:] or ["30"])[0]), int((sys.argv[4:] or ["4"])[0])
stop, refused, asked = threading.Event(), collections.Counter(), {}   # (table, id) -> confirmed


def kind(error):
    return " ".join(word if not any(c.isdigit() for c in word) else "N" for word in error.split())[:170]


def client(number, port):
    rng, n, line = random.Random(number), number, base.Pg(port, timeout=120)
    while not stop.is_set():
        n += writers
        time.sleep(rng.choice((0, 0.002, 0.02)))
        for table, row, sql in ((f"other{number}", n, f"INSERT INTO other{number} (id) VALUES ({n})"),
                                (f"made{n}", 0, f"CREATE TABLE made{n} (id INTEGER PRIMARY KEY)"),
                                (f"made{n}", 1, f"INSERT INTO made{n} (id) VALUES (1)")):
            try:
                error = line.run(sql).error
            except base.Lost as lost:
                error, line = f"no answer: {lost}", base.Pg(port, timeout=120)
            asked[table, row] = not error
            if error:
                refused[f"{sql.split()[0]} {kind(error)}"] += 1


def held(server):
    """(tables, rows) on one server"""
    line, found = base.Pg(server.pg, timeout=120), {}
    for table in sorted({table for table, _ in asked}):
        answer = line.run(f"SELECT id FROM {table}")
        found[table] = None if answer.error else {int(row[0]) for row in answer.rows}
    line.close()
    return found


def compare(title, first, second, last):
    confirmed = {key for key, ok in asked.items() if ok}

    def has(found, key):
        rows = found.get(key[0])
        return rows is not None and (key[1] == 0 or key[1] in rows)
    print(f"== {title}")
    print("confirmed, missing on the primary:", sum(not has(first, k) for k in confirmed),
          "| confirmed, missing on the replica:", sum(not has(second, k) for k in confirmed), "of", len(confirmed))
    unsure = set(asked) - confirmed
    print("refused, but on the primary:", sum(has(first, k) for k in unsure),
          "| refused, but on the replica:", sum(has(second, k) for k in unsure), "of", len(unsure))
    different = [t for t in first if first[t] != second[t]]
    print("tables that differ:", len(different), different[:5], "| a last row arrives:", last)


with tempfile.TemporaryDirectory(prefix="race-", dir=scratch, ignore_cleanup_errors=True) as folder:
    work = pathlib.Path(folder)
    options = types.SimpleNamespace(binary=red, env=[], preload=None)
    primary = base.Server(options, work / "primary", work, "primary", ("--role", "primary"))
    replica = base.Server(options, work / "replica", work, "replica",
                          ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{primary.grpc}"))
    servers = (primary, replica)

    def last_row(number):
        line = base.Pg(primary.pg, timeout=120)
        error = line.run(f"INSERT INTO marker (id) VALUES ({number})").error
        line.close()
        until, line = time.monotonic() + 60, base.Pg(replica.pg, timeout=120)
        while time.monotonic() < until:
            answer = line.run("SELECT id FROM marker")
            if not answer.error and [str(number)] in [list(map(str, row)) for row in answer.rows]:
                return f"yes ({error or 'confirmed'})"
            time.sleep(0.3)
        return f"NO, 60 s ({error or 'confirmed'})"

    try:
        primary.launch()
        line = primary.wait_ready()
        base.must(line, "CREATE TABLE marker (id INTEGER PRIMARY KEY)")
        for number in range(writers):
            base.must(line, f"CREATE TABLE other{number} (id INTEGER PRIMARY KEY)")
        line.close()
        replica.launch()
        replica.wait_ready().close()
        print("before the load, a row arrives:", last_row(1))
        threads = [threading.Thread(target=client, args=(number, primary.pg), daemon=True) for number in range(writers)]
        for thread in threads:
            thread.start()
        time.sleep(seconds)
        stop.set()
        for thread in threads:
            thread.join(150)
        print("still waiting for an answer:", sum(thread.is_alive() for thread in threads))
        print("refused:", *(f"\n  {count} x {text}" for text, count in refused.most_common(8)))
        last = last_row(2)
        compare("after the load", held(primary), held(replica), last)
        for server in servers:
            server.end()
        primary.launch()
        primary.wait_ready().close()
        replica.launch()
        replica.wait_ready().close()
        last = last_row(3)
        compare("after a new start of both", held(primary), held(replica), last)
    finally:
        stop.set()
        for server in servers:
            server.end()
        log = primary.log.read_text(encoding="utf-8", errors="replace")
        print("\n".join(line[:6000] for line in log.splitlines() if "PROBE" in line)[:200000])
        print("lines about a conflict in the primary's log:", log.count("creation conflicts"),
              "| not written to the replication log:", log.count("could not be written to the replication log"))
