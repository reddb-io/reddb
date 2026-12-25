#!/usr/bin/env python3
"""Kill a primary while clients write every kind of data, start it again and compare it with its replica.

  check-replica-kinds.py --binary path/to/red [--kills 100] [--seed n] [--must-find]

`check-crash-safety.py` does this for plain rows and transactions. This one has the statements that
don't go through them: many rows at once, VERSIONED tables, lifetimes, foreign keys, nodes, edges,
vectors, points, documents, keys, counters, settings, trees, sketches and views. Each value that a client
writes is a word that exists only once, so it is found again in any answer. After each kill:
  - the primary has what it confirmed, and a statement without an answer as a whole or not at all;
  - the replica has the same rows as the primary, for every kind.
Every kind must have been confirmed at least once, or the check fails: a statement that is refused proves nothing.
Nothing is built, and only servers started here are stopped.
"""
import argparse
import collections
import http.client
import importlib.util
import json
import pathlib
import random
import re
import shutil
import signal
import sys
import threading
import time

spec = importlib.util.spec_from_file_location("crash_safety", pathlib.Path(__file__).with_name("check-crash-safety.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

CLIENTS = 24
WORD = re.compile(r"zz([a-z]+)_(\d+)_\d+zz")
SETUP = [
    "CREATE TABLE marker (id INTEGER PRIMARY KEY)",
    "CREATE TABLE k_many (id INTEGER, note TEXT)",
    "CREATE TABLE k_keyed (id INTEGER PRIMARY KEY, note TEXT UNIQUE)",
    "CREATE INDEX k_keyed_note ON k_keyed (note) USING BTREE",
    "CREATE TABLE k_versioned (id INTEGER, note TEXT)",
    "ALTER TABLE k_versioned SET VERSIONED = true",
    "CREATE TABLE k_expires (id INTEGER, note TEXT)",
    "CREATE TABLE k_parent (id INTEGER PRIMARY KEY)",
    "INSERT INTO k_parent (id) VALUES (1), (2), (3)",
    "CREATE TABLE k_child (id INTEGER, note TEXT, up INTEGER, FOREIGN KEY (up) REFERENCES k_parent (id))",
    "CREATE GRAPH k_nodes",
    "CREATE GRAPH k_edges",
    "INSERT INTO k_edges NODE (label, n) VALUES ('a', 1)",
    "INSERT INTO k_edges NODE (label, n) VALUES ('b', 2)",
    "CREATE GRAPH k_trees",
    "INSERT INTO k_trees NODE (label, n) VALUES ('a', 1)",
    "CREATE VECTOR k_vectors DIM 2 METRIC cosine",
    "CREATE TIMESERIES k_points RETENTION 90 d",
    "CREATE DOCUMENT k_documents",
    "CREATE KV k_keys",
    "CREATE CONFIG k_config",
    "CREATE HLL k_hll",
    "CREATE SKETCH k_sketch",
    "CREATE FILTER k_filter",
    "CREATE TABLE k_source (id INTEGER PRIMARY KEY, note TEXT)",
    "INSERT INTO k_source (id, note) VALUES " + ", ".join(f"({i}, 'first')" for i in range(CLIENTS)),
    "CREATE MATERIALIZED VIEW k_view AS SELECT id, note FROM k_source",
]
# What is read back on both servers. All words of a kind must be in one of these answers.
READ = {
    "k_many": "SELECT id, note FROM k_many",
    "k_keyed": "SELECT id, note FROM k_keyed",
    "k_versioned": "SELECT id, note FROM k_versioned",
    "k_expires": "SELECT id, note FROM k_expires",
    "k_child": "SELECT id, note, up FROM k_child",
    "k_nodes": "SELECT rid, label, n FROM k_nodes",
    "k_edges": "SELECT rid, label, n, from_rid, to_rid FROM k_edges",     # `*` may leave out columns (B-475)
    "k_trees": "SELECT rid, label FROM k_trees",
    "k_vectors": "SELECT rid, content FROM k_vectors",
    "k_points": "SELECT metric, value FROM k_points",
    "k_documents": "SELECT id, note FROM k_documents",
    "k_keys": "SELECT key, value FROM k_keys",
    "k_config": "LIST CONFIG k_config",
    "k_source": "SELECT id, note FROM k_source",
    "k_view": "SELECT id, note FROM k_view",
    "k_hll": "HLL COUNT k_hll",
}


class Line(base.Http):
    """HTTP, with the whole answer."""

    def request(self, method, path, body=None):
        try:
            self.connection.request(method, path, None if body is None else json.dumps(body), self.headers)
            reply = self.connection.getresponse()
            return reply.status, reply.read().decode(errors="replace")
        except (OSError, http.client.HTTPException) as error:
            self.connection.close()
            raise base.Lost(str(error))

    def ask(self, sql):
        """(error, records)"""
        status, text = self.request("POST", "/query", {"query": sql})
        try:
            reply = json.loads(text)
        except ValueError:
            return f"{status} {text[:200]}", []
        if status != 200 or not reply.get("ok", True) or reply.get("error"):
            return f"{status} {json.dumps(reply.get('error'))[:300]}", []
        return None, [record.get("values", record) for record in (reply.get("result") or {}).get("records", [])]

    def must(self, sql):
        try:
            error, records = self.ask(sql)
        except base.Lost as lost:
            raise RuntimeError(f"no answer to {sql[:120]}: {lost}")
        if error:
            raise RuntimeError(f"{sql[:120]}: {error}")
        return records


class State:
    """What one client knows. `words` are confirmed; `rows` can be changed later."""

    def __init__(self, number):
        self.c, self.serial, self.words = number, 0, set()
        self.rows = collections.defaultdict(dict)       # collection -> key -> word
        self.counted = collections.Counter()
        self.trees = []                                 # (name, id of the root)


class Client(threading.Thread):
    KINDS = ("many", "keyed", "versioned", "changed", "expires", "child", "node", "edge", "vector", "point", "document",
             "posted", "removed", "rewritten", "keys", "incr", "setting", "rotated", "unset", "tree", "leaf", "refresh",
             "hll", "sketch", "filter")

    def __init__(self, state, target, seed, stop, only):
        super().__init__(daemon=True)
        self.s, self.target, self.stop, self.rng = state, target, stop, random.Random(seed)
        self.kinds = only or self.KINDS
        self.doubt, self.done, self.refused, self.faults = None, collections.Counter(), collections.Counter(), []

    def run(self):
        try:
            self.line = Line(self.target["http"])
            while not self.stop.is_set():
                kind = self.rng.choice(self.kinds)
                getattr(self, "do_" + kind)(kind)
        except base.Lost:
            pass
        except Exception as error:      # noqa: BLE001 - a fault of this program must be seen
            self.faults.append(f"{type(error).__name__}: {error}")

    def word(self, kind):
        self.s.serial += 1
        return f"zz{kind}_{self.s.c}_{self.s.serial}zz"

    def number(self):
        self.s.serial += 1
        return (self.s.c + 1) * 10_000_000 + self.s.serial

    def send(self, kind, sql, new=(), old=(), counter=None, path=None, body=None, method="POST"):
        """One statement, or one call of the API when `path` is given."""
        self.doubt = {"kind": kind, "new": set(new), "old": set(old), "counter": counter, "sql": (sql or f"{method} {path}")[:200]}
        if path:
            status, text = self.line.request(method, path, body)
            error = None if status in (200, 201, 204) else f"{status} {text[:200]}"
        else:
            error, text = self.line.ask(sql)
        self.doubt = None
        if error:
            self.refused[f"{kind}: {re.sub(r'[0-9]+', '#', error)[:160]}"] += 1
            return None
        self.s.words = (self.s.words - set(old)) | set(new)
        if counter:
            self.s.counted[counter] += 1
        self.done[kind] += 1
        return text if path else True

    def insert(self, kind, table, few, more="", tail="", keep=False):
        words = [self.word(kind) for _ in range(self.rng.choice(few))]
        keys = [self.number() for _ in words]
        columns, value = ("id, note, up", ", 2") if more else ("id, note", "")
        rows = ", ".join(f"({key}, '{word}'{value})" for key, word in zip(keys, words))
        if self.send(kind, f"INSERT INTO {table} ({columns}) VALUES {rows}{tail}", words) and keep:
            self.s.rows[table].update(zip(keys, words))

    def do_many(self, kind):
        self.insert(kind, "k_many", [1, 2, 3, 10, 40, 300])

    def do_keyed(self, kind):
        self.insert(kind, "k_keyed", [1, 2, 3, 10, 40, 300])

    def do_versioned(self, kind):
        self.insert(kind, "k_versioned", [1, 1, 3, 10], keep=True)

    def do_expires(self, kind):
        self.insert(kind, "k_expires", [1, 1, 3, 10], tail=" WITH EXPIRES AT 9999999999000")

    def do_child(self, kind):
        self.insert(kind, "k_child", [1, 1, 3, 10], more="up")

    def change(self, kind, table):
        """The new word replaces the old one, or the row goes."""
        rows = self.s.rows[table]
        if not rows:
            return
        key = self.rng.choice(list(rows))
        old = rows.pop(key)     # without an answer, this row isn't touched any more
        if self.rng.random() < 0.7:
            new = self.word(kind)
            if self.send(kind, f"UPDATE {table} SET note = '{new}' WHERE id = {key}", [new], [old]):
                rows[key] = new
        else:
            self.send(kind, f"DELETE FROM {table} WHERE id = {key}", [], [old])

    def do_changed(self, kind):
        self.change(kind, "k_versioned")

    def do_rewritten(self, kind):
        self.change(kind, "k_documents")

    def do_node(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 1, 3]))]
        self.send(kind, "INSERT INTO k_nodes NODE (label, n) VALUES " + ", ".join(f"('{w}', 1)" for w in words), words)

    def do_edge(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 1, 3]))]
        self.send(kind, "INSERT INTO k_edges EDGE (label, from, to) VALUES " + ", ".join(f"('{w}', 'a', 'b')" for w in words), words)

    def do_vector(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 1, 3]))]
        self.send(kind, "INSERT INTO k_vectors VECTOR (dense, content) VALUES "
                  + ", ".join(f"([{self.rng.randrange(1, 9)}, 1], '{w}')" for w in words), words)

    def do_point(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 1, 3]))]
        self.send(kind, "INSERT INTO k_points (metric, value, timestamp) VALUES "
                  + ", ".join(f"('{w}', 1.5, {time.time_ns()})" for w in words), words)

    def do_document(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 1, 3]))]
        keys = [self.number() for _ in words]
        if self.send(kind, "INSERT INTO k_documents DOCUMENT VALUES "
                     + ", ".join(f"({{id: {key}, note: '{w}'}})" for key, w in zip(keys, words)), words):
            self.s.rows["k_documents"].update(zip(keys, words))

    def do_posted(self, kind):
        word = self.word(kind)
        text = self.send(kind, None, [word], path="/collections/k_documents/documents",
                         body={"body": {"id": self.number(), "note": word}})
        if text:
            answer = json.loads(text)
            found = [x.get(name) for x in (answer, answer.get("entity") or {}) for name in ("rid", "id", "entity_id")]
            row = next((x for x in found if x is not None), None)
            if row is not None:
                self.s.rows["posted"][row] = word

    def do_removed(self, kind):
        """A DELETE by the API."""
        rows = self.s.rows["posted"]
        if rows:
            row = self.rng.choice(list(rows))
            old = rows.pop(row)
            self.send(kind, None, [], [old], path=f"/collections/k_documents/entities/{row}", method="DELETE")

    def do_keys(self, kind):
        words = [self.word(kind) for _ in range(self.rng.choice([1, 2, 5]))]
        self.send(kind, "INSERT INTO k_keys KV (key, value) VALUES " + ", ".join(f"('{w}', 1)" for w in words), words)

    def do_incr(self, kind):
        name = f"count{self.s.c}x{self.rng.randrange(2)}"
        self.send(kind, f"KV INCR k_keys.{name} BY 1", counter=("k_keys", name))

    def do_setting(self, kind):
        word, key = self.word(kind), f"s{self.number()}"
        if self.send(kind, f"PUT CONFIG k_config {key} = '{word}'", [word]):
            self.s.rows["k_config"][key] = word

    def do_rotated(self, kind):
        rows = self.s.rows["k_config"]
        if rows:
            key = self.rng.choice(list(rows))
            old, new = rows.pop(key), self.word(kind)
            if self.send(kind, f"{self.rng.choice(['PUT', 'ROTATE'])} CONFIG k_config {key} = '{new}'", [new], [old]):
                rows[key] = new

    def do_unset(self, kind):
        rows = self.s.rows["k_config"]
        if len(rows) > 2:
            key = self.rng.choice(list(rows))
            old = rows.pop(key)
            self.send(kind, f"DELETE CONFIG k_config {key}", [], [old])

    def do_tree(self, kind):
        if len(self.s.trees) > 5 or self.rng.random() < 0.7:
            return
        word = self.word(kind)
        if self.send(kind, f"CREATE TREE t{word} IN k_trees ROOT LABEL {word} MAX_CHILDREN 500", [word]):
            error, rows = self.line.ask(f"SELECT rid FROM k_trees WHERE label = '{word}'")
            if not error and rows:
                self.s.trees.append((f"t{word}", rows[0]["rid"]))

    def do_leaf(self, kind):
        if self.s.trees:
            (tree, top), word = self.rng.choice(self.s.trees), self.word(kind)
            self.send(kind, f"TREE INSERT INTO k_trees.{tree} PARENT {top} LABEL {word}", [word])

    def do_refresh(self, kind):
        """The view must be the same on both servers. The word is only in the table and in the view."""
        new, old = self.word("source"), [word for word in self.s.words if word.startswith("zzsource_")]
        self.send("source", f"UPDATE k_source SET note = '{new}' WHERE id = {self.s.c}", [new], old)
        if self.rng.random() < 0.3:
            self.send(kind, "REFRESH MATERIALIZED VIEW k_view")

    def do_hll(self, kind):
        self.send(kind, f"HLL ADD k_hll '{self.number()}'")

    def do_sketch(self, kind):
        self.send(kind, f"SKETCH ADD k_sketch 'c{self.s.c}'", counter=("k_sketch", f"c{self.s.c}"))

    def do_filter(self, kind):
        value = self.number()
        if self.send(kind, f"FILTER ADD k_filter '{value}'"):
            self.s.rows["k_filter"][value] = value


def text_of(rows):
    return sorted(json.dumps(row, sort_keys=True) for row in rows)


class Main:
    def __init__(self, options):
        self.o, self.rng = options, random.Random(options.seed)
        self.problems, self.done, self.refused, self.missing = [], collections.Counter(), collections.Counter(), collections.Counter()
        self.sketch_checks = collections.Counter()
        self.kills, self.round, self.late, self.doubts = collections.Counter(), 0, 0, collections.Counter()
        self.work = pathlib.Path(options.dir).resolve() / f"run-kinds-{options.seed}"
        self.work.mkdir(parents=True)

    def problem(self, kind, text):
        self.problems.append({"kind": kind, "round": self.round, "text": text})
        if sum(p["kind"] == kind for p in self.problems) <= 12:
            print(f"!! round {self.round}: {kind}: {text[:1200]}", flush=True)

    def load(self, server, states, seconds):
        stop = threading.Event()
        clients = [Client(state, server.target(), f"{self.o.seed}/{self.round}/{state.c}", stop, self.o.only) for state in states]
        for client in clients:
            client.start()
        time.sleep(seconds)
        if self.rng.random() < 0.3:
            threading.Thread(target=self.checkpoint, args=(server.http,), daemon=True).start()
            time.sleep(self.rng.uniform(0, 0.3))
        return clients, stop

    @staticmethod
    def checkpoint(port):
        try:
            Line(port).request("POST", "/checkpoint", {})
        except base.Lost:
            pass

    def read(self, port):
        line = Line(port)
        answers = {name: text_of(line.must(sql)) for name, sql in READ.items()}
        line.close()
        return answers

    def settle(self, port, have, clients):
        """The primary against its own answers."""
        found, line = collections.defaultdict(set), Line(port)
        for name, rows in have.items():
            if name == "k_view":
                continue
            for match in WORD.finditer("\n".join(rows)):
                found[int(match[2])].add(match[0])
        for client in clients:
            state, doubt = client.s, client.doubt or {"new": set(), "old": set(), "counter": None, "kind": "none"}
            now, before = found[state.c], state.words
            after = (before - doubt["old"]) | doubt["new"]
            if now not in (before, after):
                lost, extra = sorted(before - doubt["old"] - now), sorted(now - before - doubt["new"])
                kinds = collections.Counter(WORD.match(w)[1] for w in lost)
                self.problem("confirmed row lost" if lost else "refused row stored" if extra else "half a statement",
                             f"client {state.c}: {len(lost)} missing {dict(kinds)} {lost[:4]}, {len(extra)} too many {extra[:4]}, "
                             f"without an answer: {str(client.doubt)[:300]}")
            state.words = set(now)
            for (table, key), count in list(state.counted.items()) + ([(doubt["counter"], 0)] if doubt["counter"] else []):
                more = 1 if doubt["counter"] == (table, key) else 0
                value = self.counter(line, table, key)
                if not count <= value <= state.counted[(table, key)] + more:
                    self.problem("counter", f"{table}.{key} is {value}, but the answers allow {state.counted[(table, key)]} to {count + more}")
                state.counted[(table, key)] = value
        line.close()

    @staticmethod
    def counter(line, table, key):
        """The first whole number in the answer that isn't a part of a name."""
        if table == "k_keys":
            rows = line.must(f"SELECT value FROM k_keys WHERE key = '{key}'")
        else:
            rows = line.must(f"SKETCH COUNT k_sketch '{key}'")
        numbers = [value for row in rows for value in row.values() if isinstance(value, (int, float)) and not isinstance(value, bool)]
        numbers += [int(value) for row in rows for value in row.values() if isinstance(value, str) and value.isdigit()]
        return int(numbers[0]) if numbers else 0

    def compare(self, server, replica, states, known):
        """The replica against the primary."""
        self.marker += 1
        here = Line(server.http)
        here.must(f"INSERT INTO marker (id) VALUES ({self.marker})")
        started = time.monotonic()
        while True:
            try:
                error, rows = Line(replica.http).ask(f"SELECT id FROM marker WHERE id = {self.marker}")
            except base.Lost as lost:
                error, rows = str(lost), []
            if rows:
                break
            if replica.process.poll() is not None:
                raise RuntimeError(f"the replica ended: {replica.tail()}")
            if time.monotonic() - started > 120:
                raise RuntimeError(f"the replica doesn't follow any more: {error or 'the newest row is missing'}; {replica.tail()}")
            time.sleep(0.05)
        for attempt in range(3):
            one, two = self.read(server.http), self.read(replica.http)
            if one == two:
                self.late += attempt > 0
                break
            time.sleep(1)
        for name in READ:
            only_here = collections.Counter(one[name]) - collections.Counter(two[name])
            only_there = collections.Counter(two[name]) - collections.Counter(one[name])
            fresh = [row for row in only_here if row not in known], [row for row in only_there if row not in known]
            known.update(only_here, only_there)
            if any(fresh):
                kinds = collections.Counter(m[1] for row in fresh[0] for m in WORD.finditer(row)) or {name: len(fresh[0]) or len(fresh[1])}
                self.missing.update(kinds)
                self.problem("replica differs", f"{name}: {len(fresh[0])} rows only on the primary {dict(kinds)} {str(fresh[0][:3])[:400]}, "
                                                f"{len(fresh[1])} only on the replica {str(fresh[1][:3])[:400]}, {len(one[name])} and {len(two[name])} in total")
        there = Line(replica.http)
        for state in states:
            for (table, key), count in state.counted.items():
                if (other := self.counter(there, table, key)) != count and (table, key, count - other) not in known:
                    known.add((table, key, count - other))
                    self.missing[table] += 1
                    self.problem("replica differs", f"{table}.{key} is {count} on the primary and {other} on the replica")
            values = list(state.rows["k_filter"])
            for value in self.rng.sample(values, min(3, len(values))):
                answers = [text_of(line.must(f"FILTER CHECK k_filter '{value}'")) for line in (here, there)]
                if answers[0] != answers[1] and ("filter", value) not in known:
                    known.add(("filter", value))
                    self.missing["filter"] += 1
                    self.problem("replica differs", f"FILTER CHECK {value}: {answers}")

    def sketches(self, server, replica, states):
        """After a checkpoint of the primary, the replica has every sketch as the primary has it."""
        def differences():
            here, there = Line(server.http), Line(replica.http)
            found = []
            for state in states:
                for table, key in state.counted:
                    if table == "k_sketch":
                        one, two = (self.counter(line, table, key) for line in (here, there))
                        if one != two:
                            found.append(f"{table}.{key} is {one} on the primary and {two} on the replica")
                for value in state.rows["k_filter"]:
                    one, two = (text_of(line.must(f"FILTER CHECK k_filter '{value}'")) for line in (here, there))
                    if one != two:
                        found.append(f"FILTER CHECK {value}: {one} and {two}")
            one, two = (text_of(line.must("HLL COUNT k_hll")) for line in (here, there))
            if one != two:
                found.append(f"HLL COUNT: {one} and {two}")
            return found

        if not differences():
            self.sketch_checks["the same at the start"] += 1
            return
        self.checkpoint(server.http)
        started = time.monotonic()
        while found := differences():
            if time.monotonic() - started > 20:
                self.problem("sketch stays old", f"after a checkpoint: {len(found)} differences, {found[:5]}")
                return
            time.sleep(0.2)
        self.sketch_checks["the same after a checkpoint"] += 1

    def database(self, number, kills):
        o, folder, logs = self.o, self.work / f"db{number}", self.work / f"logs{number}"
        logs.mkdir()
        server = base.Server(o, folder / "primary", logs, "primary", ("--role", "primary"))
        replica = base.Server(o, folder / "replica", logs, "replica",
                              ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}"))
        states, known, before, self.marker = [State(c) for c in range(CLIENTS)], set(), len(self.problems), 0
        try:
            server.launch()
            server.wait_ready().close()
            line = Line(server.http)
            for sql in SETUP:
                line.must(sql)
            line.close()
            replica.launch()
            replica.wait_ready().close()
            self.compare(server, replica, states, known)
            for _ in range(kills):
                self.round += 1
                both = self.rng.random() < 0.25
                seconds = self.rng.uniform(0.1, 1.5)
                clients, stop = self.load(server, states, seconds)
                if server.process.poll() is not None:
                    self.problem("ended by itself", f"the primary, with {server.process.returncode}: {server.tail()}")
                server.end()
                if both:
                    replica.end()
                self.kills["both" if both else "primary"] += 1
                stop.set()
                for client in clients:
                    client.join(90)
                    if client.is_alive():
                        raise RuntimeError("a client still waits 90 s after the kill")
                    self.done.update(client.done)
                    self.refused.update(client.refused)
                    if client.doubt:
                        self.doubts[client.doubt["kind"]] += 1
                    for fault in client.faults:
                        self.problem("harness", fault)
                server.launch()
                server.wait_ready().close()
                self.settle(server.http, self.read(server.http), clients)
                if both:
                    replica.launch()
                    replica.wait_ready().close()
                self.compare(server, replica, states, known)
                self.sketches(server, replica, states)
                print(f"round {self.round}: {seconds:.1f} s, {sum(sum(c.done.values()) for c in clients)} confirmed, "
                      f"{sum(1 for c in clients if c.doubt)} without an answer, {len(self.problems)} problems", flush=True)
                if len(self.problems) > 200:
                    raise RuntimeError("too many problems, stopping")
            # A clean stop, then a new copy of the primary.
            server.end(signal.SIGTERM)
            server.launch()
            server.wait_ready().close()
            self.compare(server, replica, states, known)
        except (RuntimeError, base.Lost) as error:
            self.problem("stopped", str(error))
        finally:
            for one in (server, replica):
                one.end()
            if len(self.problems) == before:
                shutil.rmtree(folder, ignore_errors=True)

    def run(self):
        o, number, started = self.o, 0, time.monotonic()
        print(f"seed {o.seed}, {o.kills} kills, {CLIENTS} clients", flush=True)
        while sum(self.kills.values()) < o.kills and number < o.kills:
            self.database(number, min(12, o.kills - sum(self.kills.values())))
            number += 1
            if any(p["kind"] == "stopped" for p in self.problems) and number >= 3:
                break
        never = [kind for kind in o.only or Client.KINDS if not self.done[kind]]
        if never:
            self.problem("never confirmed", f"{never}, so this run says nothing about them")
        result = {"seed": o.seed, "kills": dict(self.kills), "minutes": round((time.monotonic() - started) / 60, 1),
                  "confirmed": dict(self.done.most_common()), "without an answer at a kill": dict(self.doubts.most_common()),
                  "refused": dict(self.refused.most_common(30)), "differences on the replica, by kind": dict(self.missing.most_common()),
                  "same only at a second look": self.late, "sketches on the replica": dict(self.sketch_checks), "problems": dict(collections.Counter(p["kind"] for p in self.problems))}
        print(json.dumps(result, indent=1, ensure_ascii=False))
        (self.work / "result.json").write_text(json.dumps({**result, "all problems": self.problems}, indent=1, ensure_ascii=False), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--kills", type=int, default=100)
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[], help="NAME=value for the server")
    parser.add_argument("--only", action="append", choices=Client.KINDS, help="only this kind; can be repeated")
    parser.add_argument("--must-find", action="store_true",
                        help="succeed only if the replica misses rows and nothing else is wrong: proof that this check finds it")
    options = parser.parse_args()
    options.preload, options.binary = None, str(pathlib.Path(options.binary).resolve())
    check = Main(options)
    check.run()
    kinds = {p["kind"] for p in check.problems}
    if options.must_find:
        print("found the rows that the replica misses, as it must" if kinds == {"replica differs"} else f"NOT AS EXPECTED: {sorted(kinds)}")
        sys.exit(kinds != {"replica differs"})
    sys.exit(1 if kinds else 0)


if __name__ == "__main__":
    main()
