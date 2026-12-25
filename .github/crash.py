#!/usr/bin/env python3
"""Kill one finished `red` program under heavy load, start it again and compare
every answer it gave with the rows it has.

  check-crash-safety.py --binary path/to/red [--case name] [--kills 100] [--seed n]

48 clients write into the same tables: INSERT, UPDATE and DELETE of one and of several
rows, transactions, refused statements, races for the same UNIQUE value. More
clients read meanwhile. After each kill:
  - every confirmed change is there, every refused or rolled back one isn't, and a
    change without an answer is there as a whole or not at all;
  - what a reader has seen isn't gone;
  - keys are unique, sums and each index agree with the table;
  - a replica has the same rows as its primary.
`big` has 200,000 rows and 8 clients, so that kills fall into long checkpoints.
`large` kills during and after one INSERT … SELECT of --rows times 1 KB.
`power`, `big-power` and `large-power` also throw away what the program hadn't forced to the disk. `pages`, `big-pages` and `large-pages` do that too, but keep some of those 4 KB pages, as
a disk may that writes them in any order. These six need root and a Linux kernel
with device-mapper. The other cases only end the process, so a
missing fsync stays unnoticed there.
Nothing is built, and only servers started here are stopped.
"""
import argparse
import collections
import ctypes
import http.client
import json
import multiprocessing
import os
import pathlib
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

PASSWORD = "made-up-password-1"
CLIENTS, WORKERS, BIG = 48, 8, 0         # `big` has fewer clients and BIG rows from the start
STYLES = ("text", "params", "prepared", "http")
WRITING = "persist_data"    # the phase in the server's log
HOT, COUNTERS, START_BALANCE = 16, 8, 1_000_000
COLOR = re.compile(r"\x1b\[[0-9;]*m")
SPAN = 100_000              # keys of one client
SCHEMA = [
    "CREATE TABLE item (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, ver INTEGER NOT NULL, "
    "v INTEGER NOT NULL, note TEXT NOT NULL, chk INTEGER NOT NULL)",
    "CREATE INDEX item_owner ON item (owner) USING BTREE",
    "CREATE INDEX item_v ON item (v) USING BTREE",
    "CREATE INDEX item_note ON item (note) USING HASH",
    "CREATE TABLE hot (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)",
    "CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
    "CREATE TABLE ledger (id INTEGER PRIMARY KEY, src INTEGER NOT NULL, dst INTEGER NOT NULL, amount INTEGER NOT NULL)",
    "CREATE TABLE claim (id INTEGER PRIMARY KEY, code TEXT NOT NULL, client INTEGER NOT NULL)",
    "CREATE UNIQUE INDEX claim_code ON claim (code)",
    "CREATE TABLE marker (id INTEGER PRIMARY KEY)",
    "INSERT INTO hot (id, balance) VALUES " + ", ".join(f"({i}, {START_BALANCE})" for i in range(HOT)),
    "INSERT INTO counter (id, n) VALUES " + ", ".join(f"({i}, 0)" for i in range(COUNTERS)),
]


class Lost(Exception):
    """The connection ended before the answer was complete."""


Answer = collections.namedtuple("Answer", "error count rows tag")


# --------------------------------------------------------------------------- connections

class Pg:
    """The PostgreSQL protocol. An answer counts when ReadyForQuery has arrived."""

    def __init__(self, port, password=None, timeout=60):
        self.prepared, self.port = {}, port
        try:
            self.socket = socket.create_connection(("127.0.0.1", port), timeout=timeout)
            self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.reader = self.socket.makefile("rb")
            user = b"root" if password else b"reddb"
            body = struct.pack("!I", 196608) + b"user\0" + user + b"\0database\0reddb\0\0"
            self.socket.sendall(struct.pack("!I", len(body) + 4) + body)
            while True:
                kind, data = self.message()
                if kind == b"R" and struct.unpack("!I", data[:4])[0] == 3:
                    self.socket.sendall(self.frame(b"p", (password or "").encode() + b"\0"))
                elif kind == b"E":
                    raise Lost("login: " + self.error(data))
                elif kind == b"Z":
                    return
        except OSError as error:
            raise Lost(str(error))

    @staticmethod
    def frame(kind, body):
        return kind + struct.pack("!I", len(body) + 4) + body

    @staticmethod
    def error(data):
        fields = {part[:1]: part[1:].decode(errors="replace") for part in data.split(b"\0") if part}
        return f"{fields.get(b'C', '')} {fields.get(b'M', '')}"

    def message(self):
        head = self.reader.read(5)
        if len(head) < 5:
            raise Lost("end of the connection")
        size = struct.unpack("!I", head[1:])[0] - 4
        data = self.reader.read(size)
        if len(data) < size:
            raise Lost("end of the connection")
        return head[:1], data

    def run(self, sql, params=None, prepare=False):
        name = b""
        if params is None:
            send = self.frame(b"Q", sql.encode() + b"\0")
        else:
            known = prepare and sql in self.prepared
            if prepare:
                name = self.prepared[sql] if known else b"s%d" % len(self.prepared)
            send = b""
            if not known:
                types = b"".join(struct.pack("!I", 23 if isinstance(p, int) else 25) for p in params)
                send = self.frame(b"P", name + b"\0" + sql.encode() + b"\0" + struct.pack("!H", len(params)) + types)
            values = b"".join(struct.pack("!I", len(p)) + p for p in (str(p).encode() for p in params))
            send += self.frame(b"B", b"\0" + name + b"\0" + struct.pack("!HH", 0, len(params)) + values + b"\0\0")
            send += self.frame(b"E", b"\0\0\0\0\0") + self.frame(b"S", b"")
        error, tag, rows, parsed = None, "", [], False
        try:
            self.socket.sendall(send)
            while True:
                kind, data = self.message()
                if kind == b"D":
                    rows.append(self.row(data))
                elif kind == b"1":
                    parsed = True
                elif kind == b"C":
                    tag = data[:-1].decode()
                elif kind == b"E":
                    error = self.error(data)
                elif kind == b"Z":
                    break
        except OSError as failure:
            raise Lost(str(failure))
        if prepare and parsed:
            self.prepared[sql] = name
        last = tag.rsplit(" ", 1)[-1]
        return Answer(error, int(last) if last.isdigit() else None, rows, tag)

    @staticmethod
    def row(data):
        count, at, row = struct.unpack("!H", data[:2])[0], 2, []
        for _ in range(count):
            size = struct.unpack("!i", data[at:at + 4])[0]
            at += 4
            if size < 0:
                row.append(None)
            else:
                row.append(data[at:at + size].decode())
                at += size
        return row

    def close(self):
        try:
            self.socket.close()
        except OSError:
            pass


class Http:
    """POST /query. An answer counts when its body is complete. No transactions."""

    def __init__(self, port, token=None):
        self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
        self.headers = {"content-type": "application/json"}
        if token:
            self.headers["authorization"] = "Bearer " + token
        try:
            self.connection.connect()
        except OSError as error:
            raise Lost(str(error))

    def post(self, path, body):
        try:
            self.connection.request("POST", path, json.dumps(body), self.headers)
            reply = self.connection.getresponse()
            return reply.status, reply.read().decode(errors="replace")
        except (OSError, http.client.HTTPException) as error:
            # A new connection is made by the caller, never in here: the statement
            # may have run, and sending it again would hide that.
            self.connection.close()
            raise Lost(str(error))

    def run(self, sql, params=None, prepare=False):
        status, text = self.post("/query", {"query": sql} if params is None else {"query": sql, "params": params})
        try:
            reply = json.loads(text)
        except ValueError:
            return Answer(f"{status} {text[:200]}", None, [], "")
        if status != 200 or not reply.get("ok", True) or reply.get("error"):
            return Answer(f"{status} {json.dumps(reply.get('error'))[:300]}", None, [], "")
        rows = []
        if sql.startswith("SELECT "):
            names = [part.strip() for part in sql[7:sql.index(" FROM ")].split(",")]
            for record in (reply.get("result") or {}).get("records", []):
                values = record.get("values", record)
                rows.append([None if values.get(n) is None else str(values[n]) for n in names])
        return Answer(None, reply.get("affected_rows"), rows, "")

    def close(self):
        self.connection.close()


# --------------------------------------------------------------------------- the clients

def checksum(key, ver, v):
    return key * 7 + ver * 13 + v


def new_client(number):
    """`least` and `most`: how many rows this client keeps in `item`."""
    return {"c": number, "rows": {}, "gone": {}, "ver": 1, "next": 0, "serial": 0,
            "least": 40 if not BIG else BIG // CLIENTS * 9 // 10, "most": 260 if not BIG else BIG // CLIENTS * 3 // 2}


class Run:
    """What one client saw in one round. `doubt` has the one change without an answer."""

    def __init__(self, state):
        self.state, self.doubt, self.problems = state, None, []
        self.ledger, self.claims, self.counted = {}, {}, collections.Counter()
        self.times = collections.defaultdict(list)
        self.done, self.refused, self.last = collections.Counter(), collections.Counter(), collections.deque(maxlen=12)


class Client(threading.Thread):
    def __init__(self, state, target, seed, stop):
        super().__init__(daemon=True)
        self.r, self.target, self.stop = Run(state), target, stop
        self.state, self.rng = state, random.Random(seed)
        self.c, self.line = state["c"], None
        self.style = STYLES[self.c % 4]

    def run(self):
        try:
            self.line = connect(self.target, self.style)
            while not self.stop.is_set():
                self.step()
        except Lost:
            pass
        except Exception as error:      # noqa: BLE001 - a fault of this program must be seen
            self.problem("harness", f"{type(error).__name__}: {error}")
        finally:
            if self.line:
                self.line.close()

    def problem(self, kind, text):
        self.r.problems.append({"kind": kind, "client": self.c, "style": self.style, "text": text[:1500],
                                "last": list(self.r.last)})

    def ask(self, sql, params=None, prepare=False):
        """Send in the style of this client. The statement is written with $1, $2, …"""
        if self.style == "text" and params:
            for number in range(len(params), 0, -1):
                value = params[number - 1]
                sql = sql.replace(f"${number}", str(value) if isinstance(value, int) else f"'{value}'")
            params = None
        started = time.monotonic()
        try:
            answer = self.line.run(sql, params, prepare and self.style == "prepared")
        except Lost:
            self.r.last.append([round(started, 4), sql[:160], str(params)[:120], "no answer"])
            raise
        self.r.last.append([round(started, 4), sql[:160], str(params)[:120], answer.error or answer.tag or answer.count])
        self.r.times[" ".join(sql.split()[:3])].append(time.monotonic() - started)
        return answer

    # one statement: (kind, sql, params, changes, expected count)
    def statement(self, rows, sign):
        rng, state = self.rng, self.state
        state["ver"] += 1
        ver = state["ver"] * sign
        choice = rng.random()
        if len(rows) < state["least"]:
            choice *= 0.38
        elif len(rows) > state["most"]:
            choice = 0.38 + choice * 0.62
        if choice < 0.38:
            count = 1 if choice < 0.27 else rng.choice([10, 100, 400] if BIG else [2, 3, 10, 40, 40, 300])
            keys = []
            while len(keys) < count:
                key = rng.choice(list(state["gone"])) if state["gone"] and count < 5 and rng.random() < 0.4 else None
                if key is None:
                    state["next"] += 1
                    key = (self.c + 1) * SPAN + state["next"] % SPAN
                if key not in rows and key not in keys:
                    keys.append(key)
            changes, params, places = {}, [], []
            for key in keys:
                v, note = rng.randrange(1000), self.note(key, ver)
                changes[key] = (ver, v, note)
                at = len(params)
                params += [key, self.c, ver, v, note, checksum(key, ver, v)]
                places.append("(" + ", ".join(f"${at + i}" for i in range(1, 7)) + ")")
            sql = "INSERT INTO item (id, owner, ver, v, note, chk) VALUES " + ", ".join(places)
            return "insert" if count == 1 else "insert many", sql, params, changes, count
        if choice < 0.72:
            key = rng.choice(list(rows))
            v = rng.randrange(1000)
            if rng.random() < 0.5:
                note = self.note(key, ver)
                return ("update", "UPDATE item SET ver = $1, v = $2, note = $3, chk = $4 WHERE id = $5",
                        [ver, v, note, checksum(key, ver, v), key], {key: (ver, v, note)}, 1)
            return ("update", "UPDATE item SET ver = $1, v = $2, chk = $3 WHERE id = $4",
                    [ver, v, checksum(key, ver, v), key], {key: (ver, v, rows[key][2])}, 1)
        low = rng.randrange(1000)
        high = low + rng.choice([1, 3, 10] if BIG else [20, 100, 400])
        hit = [key for key, row in rows.items() if low <= row[1] < high]
        if choice < 0.82:
            changes = {key: (ver, rows[key][1] + 1, rows[key][2]) for key in hit}
            return ("update many", "UPDATE item SET ver = $1, v = v + 1, chk = id * 7 + v + $2 "
                    "WHERE owner = $3 AND v >= $4 AND v < $5", [ver, ver * 13 + 1, self.c, low, high], changes, len(hit))
        if choice < 0.96:
            key = rng.choice(list(rows))
            return "delete", "DELETE FROM item WHERE id = $1", [key], {key: None}, 1
        return ("delete many", "DELETE FROM item WHERE owner = $1 AND v >= $2 AND v < $3",
                [self.c, low, high], {key: None for key in hit}, len(hit))

    def note(self, key, ver):
        size = self.rng.choice([0, 20, 60, 200]) if self.rng.random() < 0.98 else 3000
        return f"n{key}/{ver}/" + "x" * size

    def apply(self, changes):
        for key, row in changes.items():
            if row is None:
                self.state["rows"].pop(key, None)
                self.state["gone"][key] = self.state["ver"]
            else:
                self.state["rows"][key] = row
                self.state["gone"].pop(key, None)

    def refusal(self, kind, error):
        self.r.refused[f"{kind}: {error[:90]}"] += 1

    def step(self):
        choice = self.rng.random()
        if choice < 0.55:
            self.alone()
        elif choice < 0.65:
            self.read_own(self.state["rows"])
        elif choice < 0.70:
            self.count()
        elif choice < 0.73:
            self.claim()
        elif choice < 0.76:
            self.duplicate()
        elif self.style != "http":
            self.transfer() if choice < 0.84 else self.transaction()

    def alone(self):
        kind, sql, params, changes, expected = self.statement(self.state["rows"], 1)
        self.r.doubt = {"rows": changes, "ver": self.state["ver"]}
        answer = self.ask(sql, params, len(params) <= 6)
        self.r.doubt = None
        if answer.error:
            self.refusal(kind, answer.error)
            return
        if answer.count is not None and answer.count != expected:
            self.problem("count", f"{kind} reports {answer.count} rows, {expected} match")
        self.r.done[kind] += 1
        self.apply(changes)

    def duplicate(self):
        """One key exists already, so no row of the statement may be stored."""
        if not self.state["rows"]:
            return
        self.state["ver"] += 1
        ver = -self.state["ver"]
        old = self.rng.choice(list(self.state["rows"]))
        self.state["next"] += 1
        new = (self.c + 1) * SPAN + self.state["next"] % SPAN
        keys = [new, old] if self.rng.random() < 0.5 and new not in self.state["rows"] else [old]
        answer = self.ask("INSERT INTO item (id, owner, ver, v, note, chk) VALUES " + ", ".join(
            f"({key}, {self.c}, {ver}, 1, 'duplicate', {checksum(key, ver, 1)})" for key in keys))
        if answer.error is None:
            self.problem("unique", f"an INSERT with the existing key {old} was confirmed")
        else:
            self.r.done["duplicate refused"] += 1

    def read_own(self, rows):
        if rows and self.rng.random() < 0.6:
            key = self.rng.choice(list(rows))
            want = {key: rows[key]}
            answer = self.ask("SELECT id, ver, v, note, chk FROM item WHERE id = $1", [key], True)
        else:
            low, width = self.rng.randrange(1000), 2 if BIG else 200
            want = {key: row for key, row in rows.items() if low <= row[1] < low + width}
            answer = self.ask("SELECT id, ver, v, note, chk FROM item WHERE owner = $1 AND v >= $2 AND v < $3",
                              [self.c, low, low + width], True)
        if answer.error:
            self.refusal("read", answer.error)
            return
        have = {int(row[0]): (int(row[1]), int(row[2]), row[3]) for row in answer.rows}
        if have != want or len(have) != len(answer.rows):
            self.problem("own read", f"a client doesn't read its own rows ({len(answer.rows)} rows): " + difference(want, have))
        self.r.done["read"] += 1

    def count(self):
        """No update may get lost between clients."""
        key = self.rng.randrange(COUNTERS)
        self.r.doubt = {"counter": key}
        answer = self.ask("UPDATE counter SET n = n + 1 WHERE id = $1", [key], True)
        self.r.doubt = None
        if answer.error:
            self.refusal("counter", answer.error)
            return
        if answer.count not in (None, 1):
            self.problem("count", f"the counter UPDATE reports {answer.count} rows")
        self.r.counted[key] += 1
        self.r.done["counter"] += 1

    def serial(self):
        self.state["serial"] += 1
        return (self.c + 1) * 1_000_000 + self.state["serial"]

    def claim(self):
        """Several clients want the same UNIQUE value at the same time."""
        key, code = self.serial(), f"{int(time.time() * 8)}"
        self.r.doubt = {"claim": (key, code)}
        answer = self.ask("INSERT INTO claim (id, code, client) VALUES ($1, $2, $3)", [key, code, self.c], True)
        self.r.doubt = None
        if answer.error:
            self.refusal("claim", answer.error)
            return
        self.r.claims[key] = code
        self.r.done["claim"] += 1

    def begin(self):
        answer = self.ask("BEGIN")
        if answer.error:
            self.refusal("begin", answer.error)
        return answer.error is None

    def commit(self, kind, doubt):
        self.r.doubt = doubt
        answer = self.ask("COMMIT")
        self.r.doubt = None
        if answer.error is None and answer.tag == "COMMIT":
            self.r.done[kind] += 1
            return True
        self.refusal(kind, answer.error or f"COMMIT answered {answer.tag}")
        if answer.error:
            self.ask("ROLLBACK")
        return False

    def transfer(self):
        key, amount = self.serial(), self.rng.randrange(1, 100)
        src, dst = self.rng.sample(range(HOT), 2)
        if not self.begin():
            return
        for sql, params in (("UPDATE hot SET balance = balance - $1 WHERE id = $2", [amount, src]),
                            ("UPDATE hot SET balance = balance + $1 WHERE id = $2", [amount, dst]),
                            ("INSERT INTO ledger (id, src, dst, amount) VALUES ($1, $2, $3, $4)", [key, src, dst, amount])):
            answer = self.ask(sql, params, True)
            if answer.error:
                self.refusal("transfer", answer.error)
                self.ask("ROLLBACK")
                return
        if self.rng.random() < 0.15:
            self.ask("ROLLBACK")
            self.r.done["transfer rolled back"] += 1
        elif self.commit("transfer", {"ledger": (key, src, dst, amount)}):
            self.r.ledger[key] = (src, dst, amount)

    def transaction(self):
        """Rows with a negative version may never be seen by anybody else."""
        keep = self.rng.random() < 0.75
        rows, changes = dict(self.state["rows"]), {}
        if not self.begin():
            return
        for sign in [1 if keep else -1] * self.rng.choice([1, 2, 3, 6]):
            kind, sql, params, change, expected = self.statement(rows, sign)
            answer = self.ask(sql, params, len(params) <= 6)
            if answer.error:
                self.refusal("in a transaction, " + kind, answer.error)
                self.ask("ROLLBACK")
                return
            if answer.count is not None and answer.count != expected:
                self.problem("count", f"{kind} in a transaction reports {answer.count} rows, {expected} match")
            for key, row in change.items():
                changes[key] = row
                if row is None:
                    rows.pop(key, None)
                else:
                    rows[key] = row
        if keep and rows and self.rng.random() < 0.3:
            # First a value that never gets confirmed, then the final one.
            key = self.rng.choice(list(rows))
            for sign in (-1, 1):
                self.state["ver"] += 1
                ver, v = sign * self.state["ver"], self.rng.randrange(1000)
                answer = self.ask("UPDATE item SET ver = $1, v = $2, chk = $3 WHERE id = $4",
                                  [ver, v, checksum(key, ver, v), key], True)
                if answer.error:
                    self.refusal("in a transaction, twice", answer.error)
                    self.ask("ROLLBACK")
                    return
                rows[key] = changes[key] = (ver, v, rows[key][2])
        if self.rng.random() < 0.3:
            self.read_own(rows)
        if not keep:
            self.ask("ROLLBACK")
            self.r.done["transaction rolled back"] += 1
        elif self.commit("transaction", {"rows": changes, "ver": self.state["ver"]}):
            self.apply(changes)


class Reader(threading.Thread):
    """Looks at the rows of all clients while they change."""

    def __init__(self, target, seed, stop):
        super().__init__(daemon=True)
        self.target, self.rng, self.stop = target, random.Random(seed), stop
        self.seen, self.counters, self.problems, self.reads = {}, {}, [], 0

    def run(self):
        try:
            line = connect(self.target, "params")
            while not self.stop.is_set():
                self.look(line)
                self.reads += 1
        except Lost:
            pass
        except Exception as error:      # noqa: BLE001
            self.problem("harness", f"{type(error).__name__}: {error}")

    def problem(self, kind, text):
        if len(self.problems) < 20:
            self.problems.append({"kind": kind, "text": "a reader: " + text[:1500]})

    def look(self, line):
        choice = self.rng.random()
        if choice < 0.2:
            answer = line.run("SELECT SUM(balance), COUNT(*) FROM hot")
            if not answer.error and [int(float(x)) for x in answer.rows[0]] != [HOT * START_BALANCE, HOT]:
                self.problem("half a transaction", f"SUM and COUNT of the balances are {answer.rows[0]}")
        elif choice < 0.35:
            key = self.rng.randrange(COUNTERS)
            answer = line.run("SELECT n FROM counter WHERE id = $1", [key])
            if not answer.error:
                n = int(answer.rows[0][0]) if answer.rows else -1
                if n < self.counters.get(key, 0):
                    self.problem("back in time", f"counter {key} went from {self.counters[key]} to {n}")
                self.counters[key] = max(n, self.counters.get(key, 0))
        else:
            low = self.rng.randrange(1000)
            owner = self.rng.randrange(CLIENTS)
            by_owner, width = choice < 0.75 and not BIG, 2 if BIG else 15
            answer = (line.run("SELECT id, ver, v, chk, owner FROM item WHERE owner = $1", [owner]) if by_owner else
                      line.run("SELECT id, ver, v, chk, owner FROM item WHERE v >= $1 AND v < $2", [low, low + width]))
            rows = [list(map(int, row)) for row in answer.rows]
            if len({row[0] for row in rows}) != len(rows):
                twice = {key for key, n in collections.Counter(row[0] for row in rows).items() if n > 1}
                self.problem("row twice", f"one SELECT shows a key twice: {[row for row in rows if row[0] in twice][:6]}")
            for key, ver, v, chk, who in rows:
                if ver < 0:
                    self.problem("unconfirmed row", f"key {key} shows version {ver}, which no client ever committed")
                elif chk != checksum(key, ver, v):
                    self.problem("mixed row", f"key {key} shows values of two versions: {ver}, {v}, {chk}")
                if (who != owner) if by_owner else not low <= v < low + width:
                    self.problem("wrong row", f"key {key} doesn't match the condition: owner {who}, v {v}")
                if ver > self.seen.get(key, 0):
                    self.seen[key] = ver
        if answer.error:
            self.problem("reader refused", answer.error)


def connect(target, style):
    end = time.monotonic() + 10
    while True:
        try:
            if style == "http":
                return Http(target["http"], target["token"])
            return Pg(target["pg"], target["password"])
        except Lost:
            if time.monotonic() > end or not alive(target["pid"]):
                raise
            time.sleep(0.02)


def cpu_seconds(pid):
    try:
        fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    except (OSError, ValueError):
        return 0.0


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def short(rows):
    return str(dict(list(rows.items())[:4]))[:400]


def difference(want, have):
    missing = {k: want[k] for k in want if k not in have}
    extra = {k: have[k] for k in have if k not in want}
    other = {k: (want[k], have[k]) for k in want if k in have and want[k] != have[k]}
    return (f"{len(missing)} missing {short(missing)}, {len(extra)} extra {short(extra)}, "
            f"{len(other)} different (expected, found) {short(other)}")


def worker(pipe, stop):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    while True:
        job = pipe.recv()
        if job is None:
            return
        target, states, seed = job
        clients = [Client(state, target, f"{seed}/{state['c']}", stop) for state in states]
        reader = Reader(target, f"{seed}/reader/{states[0]['c']}", stop)
        for thread in [*clients, reader]:
            thread.start()
        for thread in [*clients, reader]:
            thread.join()
        pipe.send(([client.r for client in clients], (reader.seen, reader.counters, reader.problems, reader.reads)))


# --------------------------------------------------------------------------- the servers

def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def root(*command):
    done = subprocess.run(["sudo", "-n", *command], capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"{' '.join(command)}: {done.stderr.strip()}")
    return done.stdout


class Disk:
    """A small disk of its own that can lose its power."""

    def __init__(self, work, pages, rng):
        self.pages, self.rng = pages, rng
        self.image, self.folder, self.name = work / "disk.img", work / "disk", f"crash{os.getpid()}"
        self.device = f"/dev/mapper/{self.name}"
        self.folder.mkdir()
        root("modprobe", "dm-flakey")
        root("truncate", "-s", "12G", str(self.image))
        self.loop = root("losetup", "-f", "--show", str(self.image)).strip()
        sectors = root("blockdev", "--getsz", self.loop).strip()
        self.up = f"0 {sectors} linear {self.loop} 0"
        # Up for 0 seconds: every write is dropped without an error, as when the power is off.
        self.down = f"0 {sectors} flakey {self.loop} 0 0 60 1 drop_writes"
        # The kernel must not write by itself what the program didn't force.
        for name, value in (("dirty_writeback_centisecs", 0), ("dirty_expire_centisecs", 360000),
                            ("dirty_background_ratio", 60), ("dirty_ratio", 80)):
            root("sysctl", "-qw", f"vm.{name}={value}")
        root("dmsetup", "create", self.name, "--table", self.up)
        root("mkfs.ext4", "-q", self.device)
        self.mount()

    def mount(self):
        root("mount", "-o", "commit=600", self.device, str(self.folder))
        root("chown", str(os.getuid()), str(self.folder))

    def table(self, table):
        root("dmsetup", "suspend", "--nolockfs", self.name)
        root("dmsetup", "load", self.name, "--table", table)
        root("dmsetup", "resume", self.name)

    def some_pages(self):
        """The disk had written some of the pages that nobody forced, in no order."""
        libc = ctypes.CDLL(None, use_errno=True)
        libc.sync_file_range.argtypes = [ctypes.c_int, ctypes.c_int64, ctypes.c_int64, ctypes.c_uint]
        for path in sorted(self.folder.rglob("*")):
            share = self.rng.choice([0, 0.3, 0.7, 0.95])
            if not share or not path.is_file() or path.is_symlink():
                continue
            with open(path, "rb") as file:
                for at in range(0, os.fstat(file.fileno()).st_size, 4096):
                    # 1 + 2 + 4: wait, write, wait. Only these bytes, no metadata.
                    if self.rng.random() < share and libc.sync_file_range(file.fileno(), at, 4096, 7):
                        raise OSError(ctypes.get_errno(), f"sync_file_range of {path}")

    def cut(self):
        """The process is dead already, so no confirmed write can fall into the gap."""
        if self.pages:
            self.some_pages()
        self.table(self.down)
        root("umount", str(self.folder))
        root("blockdev", "--flushbufs", self.device)
        self.table(self.up)
        self.mount()

    def close(self):
        for command in (("umount", str(self.folder)), ("dmsetup", "remove", self.name), ("losetup", "-d", self.loop)):
            subprocess.run(["sudo", "-n", *command], capture_output=True)


class Server:
    def __init__(self, options, folder, logs, name="server", role=(), login=False):
        self.options, self.folder, self.name, self.role, self.login = options, folder, name, role, login
        self.folder.mkdir(parents=True)
        self.log = logs / f"{name}.log"
        self.http, self.grpc, self.wire, self.pg = free_ports(4)
        self.process, self.token = None, None
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "RUST_LOG"))}
        self.env["RUST_LOG"] = "info,reddb::checkpoint=debug"
        self.started_at = 0
        for pair in options.env:
            key, value = pair.split("=", 1)
            self.env[key] = value
        if options.preload:
            self.env["LD_PRELOAD"] = str(pathlib.Path(options.preload).resolve())
        if login:
            self.env.update({"REDDB_USERNAME": "root", "REDDB_PASSWORD": PASSWORD, "REDDB_BOOTSTRAP_PRESET": "production",
                             "REDDB_BOOTSTRAP_CERT_OUT": str(logs / f"{name}.cert"),
                             # All clients log in at once with one name, after every start.
                             "REDDB_AUTH_LOGIN_PRINCIPAL_BURST": "100000", "REDDB_AUTH_LOGIN_SCRAM_BURST": "100000"})

    def launch(self):
        written = self.env.get("REDDB_BOOTSTRAP_CERT_OUT")
        if written and os.path.exists(written):
            self.env["REDDB_CERTIFICATE_FILE"] = self.env.pop("REDDB_BOOTSTRAP_CERT_OUT")
        with open(self.log, "ab") as log:
            log.write(b"\n==== start\n")
            log.flush()
            self.started_at = log.tell()
            self.process = subprocess.Popen(
                [self.options.binary, "server", "--path", str(self.folder / "data.rdb"),
                 "--http-bind", f"127.0.0.1:{self.http}", "--grpc-bind", f"127.0.0.1:{self.grpc}",
                 "--wire-bind", f"127.0.0.1:{self.wire}", "--pg-bind", f"127.0.0.1:{self.pg}",
                 *self.role, *(("--vault", "--require-auth") if self.login else ())],
                cwd=self.folder, env=self.env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    def wait_ready(self, seconds=180):
        started, why = time.monotonic(), ""
        while time.monotonic() - started < seconds:
            if self.process.poll() is not None:
                raise RuntimeError(f"the {self.name} ended at its start with {self.process.returncode}: {self.tail()}")
            try:
                if self.login and not self.token:
                    status, text = Http(self.http).post("/auth/login", {"username": "root", "password": PASSWORD})
                    if status != 200:
                        raise Lost(text)
                    self.token = json.loads(text)["token"]
                line = Pg(self.pg, PASSWORD if self.login else None)
                answer = line.run("SELECT 1")
                if not answer.error:
                    return line
                why = answer.error
                line.close()
            except Lost as error:
                why = str(error)
            time.sleep(0.03)
        raise RuntimeError(f"the {self.name} isn't ready after {seconds} s: {why}; {self.tail()}")

    def phases(self, at=0):
        """What the checkpoints have logged since: (phase, milliseconds)."""
        with open(self.log, "rb") as log:
            log.seek(at)
            return [(line.split('phase="')[1].split('"')[0], int(line.split("elapsed_ms=")[1].split()[0]))
                    for line in COLOR.sub("", log.read().decode(errors="replace")).split("\n")[:-1]
                    if "checkpoint progress" in line and 'phase="' in line and "elapsed_ms=" in line]

    def usual_checkpoint(self):
        took = [ms for phase, ms in self.phases() if phase == "complete"][-5:]
        return max(took, default=300) / 1000

    def usual_writing(self):
        """How long the last checkpoints that ended took from WRITING to the end."""
        took, began = [], None
        for phase, ms in self.phases():
            if phase == WRITING:
                began = ms
            elif phase == "complete" and began is not None:
                took.append(ms - began)
                began = None
        return max(took[-5:], default=100) / 1000

    def killed_inside(self):
        """The phase of the checkpoint that the kill has interrupted, if any."""
        last = (self.phases(self.started_at) or [("complete", 0)])[-1][0]
        return None if last == "complete" else last

    def tail(self):
        return self.log.read_text(errors="replace")[-1500:]

    def end(self, how=signal.SIGKILL):
        self.token = None
        if self.process and self.process.poll() is None:
            self.process.send_signal(how)
            try:
                self.process.wait(90)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(30)
                raise RuntimeError(f"the {self.name} didn't stop within 90 s after signal {how}")

    def target(self):
        return {"http": self.http, "pg": self.pg, "token": self.token, "pid": self.process.pid,
                "password": PASSWORD if self.login else None}


# --------------------------------------------------------------------------- the comparison

def ints(rows):
    return [tuple(None if x is None else int(float(x)) for x in row) for row in rows]


class Watch(threading.Thread):
    """Says what the servers do while a statement of the comparison gets no answer for 20 s."""
    waiting, servers, told = None, [], 0

    def run(self):
        while True:
            time.sleep(1)
            now = Watch.waiting
            if now and time.monotonic() - now[0] > 20 and Watch.told < 4:
                Watch.told += 1
                self.tell(now)
                while Watch.waiting is now:
                    time.sleep(0.5)
                print(f"?? waited {time.monotonic() - now[0]:.0f} s in total", flush=True)

    def tell(self, now):
        asked = next((s.name for s in Watch.servers if s.pg == now[1]), now[1])
        print(f"?? no answer for {time.monotonic() - now[0]:.0f} s from the {asked}: {now[2][:150]} {str(now[3])[:80]}", flush=True)
        for server in Watch.servers:
            pid = server.process.pid if server.process else 0
            print(f"?? {server.name}: process {pid}, ended {server.process.poll() if pid else None}, "
                  f"log since its start:\n{server.log.read_bytes()[server.started_at:][-6000:].decode(errors='replace')}", flush=True)
            for path in ("/health", "/ready", "/replication/status"):
                try:
                    ask = http.client.HTTPConnection("127.0.0.1", server.http, timeout=5)
                    ask.request("GET", path)
                    reply = ask.getresponse()
                    print(f"?? {server.name} {path}: {reply.status} {reply.read()[:1500].decode(errors='replace')}", flush=True)
                    ask.close()
                except (OSError, http.client.HTTPException) as error:
                    print(f"?? {server.name} {path}: {error!r}", flush=True)
            try:
                other = Pg(server.pg, timeout=5)
                began = time.monotonic()
                answer = other.run("SELECT id FROM item WHERE id = 1000000")
                print(f"?? {server.name}: a read by id answers in {time.monotonic() - began:.2f} s: {answer.error}", flush=True)
                other.close()
            except Lost as error:
                print(f"?? {server.name}: a read by id: {error}", flush=True)
            # Twice, to see what moves.
            for _ in range(2):
                print(f"?? {server.name}: {cpu_seconds(pid):.2f} s of processor time", flush=True)
                done = subprocess.run(["sudo", "-n", "timeout", "60", "gdb", "-p", str(pid), "-batch", "-nx", "-ex", "set pagination off",
                                       "-ex", "thread apply all -q bt 40"], capture_output=True, text=True, errors="replace")
                print(f"?? {server.name}, stacks:\n{(done.stdout or done.stderr)[-120000:]}", flush=True)
                time.sleep(2)


def must(line, sql, params=None, prepare=False):
    try:
        Watch.waiting = (time.monotonic(), getattr(line, "port", None), sql, params)
        answer = line.run(sql, params, prepare)
    except Lost as error:
        raise RuntimeError(f"no answer to {sql[:120]}: {error}")
    finally:
        Watch.waiting = None
    if answer.error:
        raise RuntimeError(f"{sql[:120]}: {answer.error}")
    return answer.rows


class Epoch:
    """One database from its creation to its last kill."""

    def __init__(self, main):
        self.main = main
        self.states = [new_client(c) for c in range(CLIENTS)]
        self.ledger, self.claims, self.counters = {}, {}, {k: 0 for k in range(COUNTERS)}
        self.markers, self.before = 0, {}

    def fill(self, line):
        """The rows that `big` has before the first kill."""
        rows = []
        for state in self.states:
            for number in range(1, BIG // CLIENTS + 1):
                key, v = (state["c"] + 1) * SPAN + number, self.main.rng.randrange(1000)
                state["rows"][key] = (1, v, f"n{key}/1/" + "x" * self.main.rng.choice([0, 20, 60, 200]))
                rows.append(f"({key}, {state['c']}, 1, {v}, '{state['rows'][key][2]}', {checksum(key, 1, v)})")
            state["next"] = BIG // CLIENTS
        self.main.rng.shuffle(rows)
        for at in range(0, len(rows), 1000):
            must(line, "INSERT INTO item (id, owner, ver, v, note, chk) VALUES " + ", ".join(rows[at:at + 1000]))

    def compare(self, line, runs, readers):
        """The rows after a start against all answers of the round before."""
        table = self.compare_items(line, runs)
        self.compare_seen(table, readers)
        self.compare_money(line, runs, readers)
        self.compare_claims(line, runs)
        self.compare_indexes(line, table)
        return table

    def compare_items(self, line, runs):
        bad, table = self.main.problem, {}
        for key, owner, ver, v, note, chk in must(line, "SELECT id, owner, ver, v, note, chk FROM item"):
            key, owner, ver, v, chk = int(key), int(owner), int(ver), int(v), int(chk)
            if key in table:
                bad("key twice", f"item has the key {key} twice: {table[key]} and {(ver, v, note)}"[:600])
            if ver < 0:
                bad("refused row stored", f"item {key} has version {ver} of a refused or rolled back statement")
            if chk != checksum(key, ver, v) or owner != key // SPAN - 1:
                bad("mixed row", f"item {key}: {owner}, {ver}, {v}, {chk}")
            table[key] = (ver, v, note)
        by_client = collections.defaultdict(dict)
        for key, row in table.items():
            by_client[key // SPAN - 1][key] = row
        for run in runs:
            self.settle(run, by_client[run.state["c"]])
        return table

    def settle(self, run, have):
        """The rows of one client: as confirmed, or with the change that got no answer."""
        state, doubt = run.state, run.doubt or {}
        if "rows" in doubt and have != state["rows"]:
            after, gone = dict(state["rows"]), dict(state["gone"])
            for key, row in doubt["rows"].items():
                if row is None:
                    after.pop(key, None)
                    gone[key] = doubt["ver"]
                else:
                    after[key] = row
                    gone.pop(key, None)
            if have == after:
                state["rows"], state["gone"] = after, gone
                self.main.total["without an answer, stored"] += 1
        elif "rows" in doubt:
            self.main.total["without an answer, not stored"] += 1
        if have == state["rows"]:
            return
        missing = any(key not in have for key in state["rows"])
        self.main.problem("confirmed row lost" if missing else "rows differ",
                          f"client {state['c']} ({STYLES[state['c'] % 4]}): {difference(state['rows'], have)}; "
                          f"without an answer: {str(doubt)[:500]}; last statements: {json.dumps(list(run.last))[:1500]}")
        for key in state["rows"]:
            if key not in have:
                state["gone"][key] = state["ver"]
        state["rows"] = dict(have)
        state["gone"] = {key: ver for key, ver in state["gone"].items() if key not in have}

    def compare_seen(self, table, readers):
        for seen, _, _, _ in readers:
            for key, ver in seen.items():
                if key in table:
                    if table[key][0] < ver:
                        self.main.problem("shown, then gone", f"a reader saw version {ver} of item {key}; now it has {table[key][0]}")
                    continue
                gone = self.states[key // SPAN - 1]["gone"].get(key)
                if gone is None or gone < ver:
                    self.main.problem("shown, then gone", f"a reader saw version {ver} of item {key}; now it is gone, deleted at {gone}")

    def compare_money(self, line, runs, readers):
        bad = self.main.problem
        rows = {row[0]: row[1:] for row in ints(must(line, "SELECT id, src, dst, amount FROM ledger"))}
        maybe = {}
        for run in runs:
            self.ledger.update(run.ledger)
            if run.doubt and "ledger" in run.doubt:
                key, *rest = run.doubt["ledger"]
                maybe[key] = tuple(rest)
        for key, row in self.ledger.items():
            if rows.get(key) != row:
                bad("confirmed row lost", f"ledger {key} should be {row} and is {rows.get(key)}")
        for key, row in rows.items():
            if key not in self.ledger and maybe.get(key) != row:
                bad("refused row stored", f"ledger {key} {row} was never confirmed")
        self.ledger = rows
        have = dict(ints(must(line, "SELECT id, n FROM counter")))
        for key in range(COUNTERS):
            low = self.counters[key] + sum(run.counted[key] for run in runs)
            high = low + sum(1 for run in runs if run.doubt and run.doubt.get("counter") == key)
            if not low <= have.get(key, -1) <= high:
                bad("counter", f"counter {key} is {have.get(key)}, but the answers allow {low} to {high}")
            shown = max((counters.get(key, 0) for _, counters, _, _ in readers), default=0)
            if shown > have.get(key, -1):
                bad("shown, then gone", f"a reader saw counter {key} at {shown}; now it is {have.get(key)}")
            self.counters[key] = have.get(key, 0)
        balance = {i: START_BALANCE for i in range(HOT)}
        for src, dst, amount in rows.values():
            balance[src] -= amount
            balance[dst] += amount
        have = dict(ints(must(line, "SELECT id, balance FROM hot")))
        if have != balance:
            bad("sum", "balances and ledger differ (expected, found): "
                + str({k: (balance[k], have.get(k)) for k in balance if balance[k] != have.get(k)}))
            raise RuntimeError("the balances don't agree with the ledger any more, so this database isn't used further")

    def compare_claims(self, line, runs):
        bad = self.main.problem
        rows = {int(row[0]): row[1] for row in must(line, "SELECT id, code FROM claim")}
        maybe = {}
        for run in runs:
            self.claims.update(run.claims)
            if run.doubt and "claim" in run.doubt:
                key, code = run.doubt["claim"]
                maybe[key] = code
        for key, code in self.claims.items():
            if rows.get(key) != code:
                bad("confirmed row lost", f"claim {key} should have the code {code} and has {rows.get(key)}")
        for key, code in rows.items():
            if key not in self.claims and maybe.get(key) != code:
                bad("refused row stored", f"claim {key} with the code {code} was never confirmed")
        for code, count in collections.Counter(rows.values()).items():
            if count > 1:
                bad("unique", f"{count} rows have the UNIQUE code {code}")
        self.claims = rows

    def compare_indexes(self, line, table, where="", few=False):
        """The same rows, found in every other way."""
        rng = self.main.rng

        def same(sql, want, params):
            have = sorted(int(row[0]) for row in must(line, sql, params, True))
            if have != sorted(want):
                missing, extra = sorted(set(want) - set(have))[:8], sorted(set(have) - set(want))[:8]
                twice = [key for key, n in collections.Counter(have).items() if n > 1][:8]
                self.main.problem("index", f"{where}{sql} {str(params)[:80]}: {len(have)} rows instead of {len(want)}, "
                                           f"missing {missing}, too many {extra}, twice {twice}")
        owners, notes = collections.defaultdict(list), collections.defaultdict(list)
        for key, row in table.items():
            owners[key // SPAN - 1].append(key)
            notes[row[2]].append(key)
        # Every row through the ordered index, in pieces, and a few other ranges.
        by_v = collections.defaultdict(list)
        for key, row in table.items():
            by_v[row[1]].append(key)
        ranges = [(low, low + 40) for low in range(0, max(by_v, default=0) + 1, 40)]
        for _ in range(4 if few else 12):
            low = rng.randrange(1010)
            ranges.append((low, low + rng.choice([1, 5, 60, 500])))
        for low, high in ranges:
            same("SELECT id FROM item WHERE v >= $1 AND v < $2", [key for v in range(low, high) for key in by_v.get(v, ())], [low, high])
        # By the primary key: what the last round has changed, and some of the others.
        keys, changed = list(table), [key for key, row in table.items() if self.before.get(key) != row]
        for key in {*rng.sample(changed, min(len(changed), 50 if few else 3000)), *rng.sample(keys, min(len(keys), 20 if few else 200))}:
            same("SELECT id FROM item WHERE id = $1", [key], [key])
        gone = [key for state in self.states for key in state["gone"] if key not in table]
        now = [key for key in self.before if key not in table]
        for key in {*rng.sample(now, min(len(now), 50 if few else 1000)), *rng.sample(gone, min(len(gone), 8 if few else 100))}:
            same("SELECT id FROM item WHERE id = $1", [], [key])
        if not few:
            self.before = table
        if not BIG:
            for owner in range(CLIENTS):
                same("SELECT id FROM item WHERE owner = $1", owners[owner], [owner])
            for key in rng.sample(keys, min(len(keys), 8 if few else 30)):
                same("SELECT id FROM item WHERE note = $1", notes[table[key][2]], [table[key][2]])
        values = sorted(row[1] for row in table.values())
        have = ints(must(line, "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM item"))[0]
        if values and have != (len(values), sum(values), values[0], values[-1]):
            self.main.problem("sum", f"{where}COUNT, SUM, MIN, MAX of item are {have} instead of "
                                     f"{(len(values), sum(values), values[0], values[-1])}")
        for order, want in (("ASC", values[:25]), ("DESC", values[::-1][:25])):
            have = [int(row[0]) for row in must(line, f"SELECT v FROM item ORDER BY v {order} LIMIT 25")]
            if have != want:
                self.main.problem("index", f"{where}ORDER BY v {order} LIMIT 25 gives {have} instead of {want}")

    def still_unique(self, line, table):
        for key in self.main.rng.sample(list(table), min(len(table), 3)):
            if not line.run(f"INSERT INTO item (id, owner, ver, v, note, chk) VALUES ({key}, 0, -1, 0, 'x', 0)").error:
                self.main.problem("unique", f"after the start, a second item {key} was accepted")
        for code in self.main.rng.sample(sorted(self.claims.values()), min(len(self.claims), 3)):
            if not line.run(f"INSERT INTO claim (id, code, client) VALUES (999, '{code}', 0)").error:
                self.main.problem("unique", f"after the start, a second claim {code} was accepted")

    def compare_replica(self, line, replica):
        """Wait until the replica has the newest row, then compare all tables."""
        self.markers += 1
        must(line, f"INSERT INTO marker (id) VALUES ({self.markers})")
        started, other, last = time.monotonic(), None, "no answer"
        while time.monotonic() - started < 120:
            try:
                other = other or Pg(replica.pg)
                answer = other.run(f"SELECT id FROM marker WHERE id = {self.markers}")
                last = answer.error or f"{len(answer.rows)} rows"
                if answer.rows:
                    break
            except Lost as error:
                other, last = None, str(error)
                if replica.process.poll() is not None:
                    raise RuntimeError(f"the replica ended: {replica.tail()}")
            time.sleep(0.05)
        else:
            self.main.problem("replica behind", f"the newest row isn't on the replica after 120 s: {last}; {replica.tail()}")
            raise RuntimeError("the replica doesn't follow any more")
        self.main.catch_up.append(time.monotonic() - started)
        table = {}
        for name, columns in (("item", "id, owner, ver, v, note, chk"), ("hot", "id, balance"), ("counter", "id, n"),
                              ("ledger", "id, src, dst, amount"), ("claim", "id, code, client"), ("marker", "id")):
            here, there = (sorted(map(tuple, must(x, f"SELECT {columns} FROM {name}"))) for x in (line, other))
            if here != there:
                a, b = set(here), set(there)
                self.main.problem("replica differs", f"{name}: {len(a - b)} rows only on the primary {str(sorted(a - b)[:4])[:400]}, "
                                                     f"{len(b - a)} only on the replica {str(sorted(b - a)[:4])[:400]}, "
                                                     f"{len(here)} and {len(there)} rows in total")
            if name == "item":
                table = {int(row[0]): (int(row[2]), int(row[3]), row[4]) for row in there}
        self.compare_indexes(other, table, "replica: ", few=True)
        other.close()


class Main:
    def __init__(self, options):
        self.options, self.rng = options, random.Random(options.seed)
        self.problems, self.total, self.refused = [], collections.Counter(), collections.Counter()
        self.kills, self.round, self.starts, self.catch_up, self.reads = collections.Counter(), 0, [], [], 0
        self.times, self.busy, self.inside = collections.defaultdict(list), [], collections.Counter()
        self.big = options.case.startswith("big")
        self.work, self.broken = pathlib.Path(options.dir).resolve() / f"run-{options.case}-{options.seed}", False
        self.work.mkdir(parents=True)
        self.stop = multiprocessing.Event()
        Watch(daemon=True).start()
        self.pipes = []
        for _ in range(WORKERS):
            here, there = multiprocessing.Pipe()
            multiprocessing.Process(target=worker, args=(there, self.stop), daemon=True).start()
            self.pipes.append(here)
        self.disk = Disk(self.work, options.case.endswith("pages"), self.rng) if options.case.endswith(("power", "pages")) else None

    def problem(self, kind, text):
        self.problems.append({"kind": kind, "round": self.round, "text": text})
        if sum(p["kind"] == kind for p in self.problems) <= 5:
            print(f"!! round {self.round}: {kind}: {text}", flush=True)

    def load(self, epoch, server, seconds, kill, aim=True):
        """All clients work until `kill` ends the server, or until they are told to stop."""
        self.stop.clear()
        target = server.target()
        started, cpu = time.monotonic(), cpu_seconds(target["pid"])
        share = CLIENTS // WORKERS
        for i, pipe in enumerate(self.pipes):
            pipe.send((target, epoch.states[i * share:(i + 1) * share], f"{self.options.seed}/{self.round}"))
        time.sleep(seconds)
        if aim and self.rng.random() < (0.85 if self.big else 0.4):
            # So that the end falls into the part of a checkpoint that writes the
            # table. Others start by themselves.
            at, end = server.log.stat().st_size, time.monotonic() + 40
            threading.Thread(target=self.checkpoint, args=(target,), daemon=True).start()
            while WRITING not in dict(server.phases(at)) and time.monotonic() < end:
                time.sleep(0.001)
            if not server.phases(at):
                self.problem("harness", "no line about a checkpoint in the log within 40 s after the request")
            time.sleep(self.rng.uniform(0, server.usual_writing()))
        self.busy.append((cpu_seconds(target["pid"]) - cpu) / (time.monotonic() - started))
        failed = None
        try:
            kill()
        except RuntimeError as error:
            failed = error
        runs, readers = [], []
        for pipe in self.pipes:
            if not pipe.poll(150):
                self.broken = True
                raise RuntimeError("clients still wait for an answer 150 s after the end of the round")
            some, reader = pipe.recv()
            runs += some
            readers.append(reader)
        epoch.states = [run.state for run in runs]
        done = 0
        for run in runs:
            for problem in run.problems:
                self.problem(problem["kind"], json.dumps(problem))
            self.total.update(run.done)
            for name, times in run.times.items():
                self.times[name] += times
            self.refused.update(run.refused)
            done += sum(run.done.values())
        for _, _, problems, reads in readers:
            self.reads += reads
            for problem in problems:
                self.problem(problem["kind"], problem["text"])
        if failed:
            raise failed
        return runs, readers, done

    def checkpoint(self, target):
        try:
            Http(target["http"], target["token"]).post("/checkpoint", {})
            self.total["checkpoints by request"] += 1
        except Lost:
            self.total["checkpoints cut off"] += 1

    def start(self, server):
        """Sometimes the server is killed again while it starts."""
        while True:
            started = time.monotonic()
            server.launch()
            if self.rng.random() < 0.15:
                time.sleep(self.rng.uniform(0, (self.starts or [0.5])[-1]))
                if server.process.poll() is None:
                    server.end()
                    self.cut()
                    self.kills["during a start"] += 1
                    continue
            line = server.wait_ready()
            self.starts.append(time.monotonic() - started)
            return line

    def cut(self):
        if self.disk:
            self.disk.cut()

    def epoch(self, number, kills):
        o = self.options
        base = (self.disk.folder if self.disk else self.work) / f"db{number}"
        logs = self.work / f"logs{number}"
        logs.mkdir()
        replica = None
        if o.case == "replica":
            server = Server(o, base / "primary", logs, "primary", ("--role", "primary"))
            replica = Server(o, base / "replica", logs, "replica",
                             ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{server.grpc}"))
        else:
            server = Server(o, base / "server", logs, login=o.case == "login")
        epoch, problems_before = Epoch(self), len(self.problems)
        Watch.servers = [one for one in (server, replica) if one]
        try:
            server.launch()
            line = server.wait_ready()
            for sql in SCHEMA:
                if not (self.big and ("item_owner" in sql or "item_note" in sql)):
                    must(line, sql)
            if self.big:
                started = time.monotonic()
                epoch.fill(line)
                self.checkpoint(server.target())
                print(f"{BIG} rows in {time.monotonic() - started:.1f} s, last checkpoint {server.usual_checkpoint():.2f} s, "
                      f"{server.usual_writing():.2f} s of them writing", flush=True)
            if number == 0:
                for sql in ("SELECT id FROM item WHERE owner = 5", "SELECT id FROM item WHERE v >= 5 AND v < 9",
                            "SELECT id FROM item WHERE id = 5", "SELECT id FROM item WHERE note = 'a'"):
                    print(sql, "→", line.run("EXPLAIN " + sql).rows[:4], flush=True)
            if replica:
                replica.launch()
                replica.wait_ready().close()
            if self.options.seconds:
                line.close()
                runs, readers, _ = self.load(epoch, server, self.options.seconds, self.stop.set, aim=False)
                line = server.wait_ready()
                epoch.compare(line, runs, readers)
            end = self.killed() + kills
            while self.killed() < end:
                self.round += 1
                line = self.one_round(epoch, server, replica, line)
                if len(self.problems) > 300:
                    raise RuntimeError("too many problems, stopping")
            # Twice a clean stop: first the log is read again, then hardly anything of it.
            for _ in range(2):
                line.close()
                server.end(signal.SIGTERM)
                server.launch()
                line = server.wait_ready()
                epoch.compare(line, [Run(state) for state in epoch.states], [])
            line.close()
        except (RuntimeError, Lost) as error:
            self.problem("stopped", str(error))
        finally:
            for one in (server, replica):
                if one:
                    one.end()
            if len(self.problems) == problems_before:
                shutil.rmtree(base, ignore_errors=True)
            elif self.disk:
                shutil.copytree(base, self.work / f"db{number}")
                shutil.rmtree(base, ignore_errors=True)

    def large(self):
        """One INSERT … SELECT of several hundred MB, killed while it runs and after its answer."""
        o, memory = self.options, []
        base = (self.disk.folder if self.disk else self.work) / "db0"
        server = Server(o, base, self.work)
        try:
            server.launch()
            line = server.wait_ready()
            must(line, "CREATE TABLE source (id INTEGER NOT NULL, body TEXT NOT NULL)")
            for at in range(0, o.rows, 1000):
                rows = (f"({key}, '{key:010}{'y' * 990}')" for key in range(at, min(at + 1000, o.rows)))
                must(line, "INSERT INTO source (id, body) VALUES " + ", ".join(rows))
            usual = None
            while self.killed() < o.kills:
                self.round += 1
                table = f"copy{self.round}"
                must(line, f"CREATE TABLE {table} (id INTEGER NOT NULL, body TEXT NOT NULL)")
                answers, started = [], time.monotonic()

                def insert(line=line, table=table, answers=answers):
                    try:
                        answers.append((line.run(f"INSERT INTO {table} (id, body) SELECT id, body FROM source"), time.monotonic()))
                    except Lost:
                        pass

                thread = threading.Thread(target=insert, daemon=True)
                thread.start()
                if usual is None or self.round % 2:
                    thread.join(600)
                    if not answers:
                        raise RuntimeError(f"no answer to the large INSERT within 600 s: {server.tail()}")
                    if usual is None:
                        usual = answers[0][1] - started
                    time.sleep(self.rng.choice([0, 0, self.rng.uniform(0, 1)]))
                else:
                    time.sleep(self.rng.uniform(usual * 0.3, usual * 1.05))
                seconds = time.monotonic() - started
                before = list(answers)
                logs = sum(f.stat().st_size for f in base.rglob("*wal*") if f.is_file())
                server.end()
                self.cut()
                self.kills["of the server"] += 1
                thread.join(60)
                line.close()
                answer = (before or answers or [(None, 0)])[0][0]
                if answer and answer.error:
                    raise RuntimeError(f"the large INSERT is refused: {answer.error}")
                again = time.monotonic()
                server.launch()
                line = server.wait_ready(600)
                self.starts.append(time.monotonic() - again)
                peak = [x.split()[1] for x in pathlib.Path(f"/proc/{server.process.pid}/status").read_text().splitlines() if x.startswith("VmHWM")]
                memory.append(int(peak[0]) // 1024)
                have = sorted(int(row[0]) for row in must(line, f"SELECT id FROM {table}"))
                if have != list(range(o.rows)) and (answer or have):
                    self.problem("confirmed row lost" if answer else "half a statement",
                                 f"{len(have)} of {o.rows} rows, the INSERT was {'confirmed' if answer else 'not confirmed'}")
                bodies = must(line, f"SELECT COUNT(*) FROM {table} WHERE body LIKE '%yyyyyyyyyy'")
                if int(bodies[0][0]) != len(have):
                    self.problem("mixed row", f"{bodies[0][0]} of {len(have)} rows have their text")
                if int(must(line, "SELECT COUNT(*) FROM source")[0][0]) != o.rows:
                    self.problem("confirmed row lost", "rows of the source are missing")
                self.total["large INSERT confirmed" if answer else "large INSERT without an answer, " + ("stored" if have else "not stored")] += 1
                print(f"kill {self.killed()}: after {seconds:.1f} s, {'confirmed' if answer else 'no answer'}, logs {logs >> 20} MB, "
                      f"{len(have)} rows, start {self.starts[-1]:.1f} s with at most {memory[-1]} MB, {len(self.problems)} problems", flush=True)
                must(line, f"DROP TABLE {table}")
        except (RuntimeError, Lost) as error:
            self.problem("stopped", str(error))
        finally:
            server.end()
            if not self.problems:
                shutil.rmtree(base, ignore_errors=True)

    def one_round(self, epoch, server, replica, line):
        seconds = self.rng.uniform(0.15, 4 if self.big else 2.5) if self.rng.random() < 0.9 else 6
        how = self.rng.random()
        victims = [server] if not replica or how < 0.6 else [replica] if how < 0.8 else [server, replica]
        clean = not replica and how > 0.95
        name = "clean stops" if clean else "of the " + " and the ".join(v.name for v in victims)

        def kill():
            if server not in victims:
                self.stop.set()
            for victim in victims:
                if victim.process.poll() is not None:
                    self.problem("ended by itself", f"the {victim.name}, with {victim.process.returncode}: {victim.tail()}")
                victim.end(signal.SIGTERM if clean else signal.SIGKILL)
            self.cut()
            self.kills[name] += 1

        line.close()
        runs, readers, done = self.load(epoch, server, seconds, kill)
        phase = server.killed_inside() if server in victims and not clean else None
        if phase:
            self.inside[phase] += 1
        line = self.start(server) if server in victims else server.wait_ready()
        table = epoch.compare(line, runs, readers)
        epoch.still_unique(line, table)
        if replica:
            if replica in victims:
                self.start(replica).close()
            epoch.compare_replica(line, replica)
        print(f"round {self.round}: {seconds:.1f} s, {done} confirmed, server on {self.busy[-1]:.1f} cores, {sum(1 for run in runs if run.doubt)} changes without "
              f"an answer, {len(table)} items, start {self.starts[-1] if self.starts else 0:.2f} s, {name}"
              f"{', inside a checkpoint: ' + phase if phase else ''}, {len(self.problems)} problems", flush=True)
        return line

    def killed(self):
        return sum(count for name, count in self.kills.items() if name != "clean stops")

    def run(self):
        o, number, started = self.options, 0, time.monotonic()
        print(f"seed {o.seed}, case {o.case}, {o.kills} kills, {CLIENTS} clients", flush=True)
        try:
            if o.case.startswith("large"):
                self.large()
            elif o.seconds:
                self.epoch(0, 0)
                print(f"server on {self.busy[0]:.1f} cores", flush=True)
            while not o.seconds and not o.case.startswith("large") and self.killed() < o.kills and number < o.kills and not self.broken:
                self.epoch(number, min(25, o.kills - self.killed()))
                number += 1
                if len({p["round"] for p in self.problems}) >= o.enough:
                    break
        finally:
            for pipe in self.pipes:
                pipe.send(None)
            if self.disk:
                self.disk.close()
        starts = sorted(self.starts)
        result = {"seed": o.seed, "case": o.case, "databases": number, "rounds": self.round, "kills": dict(self.kills),
                  "minutes": round((time.monotonic() - started) / 60, 1),
                  "kills inside a checkpoint, by phase": dict(self.inside),
                  "confirmed": dict(self.total.most_common()), "reads by others": self.reads,
                  "milliseconds: median, 95%, longest, number": {
                      name: [*(round(times[int(len(times) * part)] * 1000, 1) for part in (0.5, 0.95)), round(times[-1] * 1000, 1), len(times)]
                      for name, times in sorted((name, sorted(times)) for name, times in self.times.items())},
                  "refused": dict(self.refused.most_common(25)),
                  "start seconds": {"median": round(starts[len(starts) // 2], 2), "longest": round(starts[-1], 2)} if starts else {},
                  "replica behind, longest seconds": round(max(self.catch_up), 2) if self.catch_up else None,
                  "problems": dict(collections.Counter(p["kind"] for p in self.problems))}
        print(json.dumps(result, indent=1, ensure_ascii=False))
        (self.work / "result.json").write_text(json.dumps({**result, "all problems": self.problems}, indent=1, ensure_ascii=False),
                                               encoding="utf-8")
        return self.problems


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--case", choices=["plain", "login", "replica", "power", "big", "big-power", "large", "large-power",
                                           "pages", "big-pages", "large-pages"], default="plain")
    parser.add_argument("--kills", type=int, default=100)
    parser.add_argument("--seed", type=int, default=random.SystemRandom().randrange(1 << 31))
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[], help="NAME=value for the server")
    parser.add_argument("--preload", help="a library that the server loads first, to check this check")
    parser.add_argument("--seconds", type=float, default=0, help="only this load, without a kill, to see how long the answers take")
    parser.add_argument("--rows", type=int, default=200_000, help="rows of `big` before the first kill")
    parser.add_argument("--enough", type=int, default=10, help="stop after this many rounds with a problem")
    parser.add_argument("--must-find", action="store_true",
                        help="succeed only if a confirmed change got lost: proof that this check finds it")
    options = parser.parse_args()
    options.binary = str(pathlib.Path(options.binary).resolve())
    if options.case.startswith("big"):
        global CLIENTS, WORKERS, BIG
        CLIENTS, WORKERS, BIG = 8, 4, options.rows
    problems = Main(options).run()
    if options.must_find:
        found = any(p["kind"] in ("confirmed row lost", "rows differ", "counter", "stopped") for p in problems)
        print("found the loss, as it must" if found else "THE LOSS WAS NOT FOUND")
        sys.exit(0 if found else 1)
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
