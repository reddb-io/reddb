#!/usr/bin/env python3
"""Record every write of a busy server, then cut the power at many moments of that one recording.

  check-power-cuts.py --binary path/to/red [--cuts 150] [--seconds 40] [--seed n] [--must-find]

The kernel's `dm-log-writes` stores each write and each flush of the disk in the order in which
they ended. For a moment between two flushes, a real disk holds everything before the first of the
two, and any part of what came after it. So one recording gives as many power cuts as we want,
also the ones between the blocks of one write, which a kill can never show.

32 clients write rows of their own, one statement after the other. After a cut the server has to
start, and each client's rows have to be exactly what its first m statements leave, for an m that
is not smaller than the number of answers it had before the cut.

With --damage there is no cut inside a write. One block of the log that was already flushed gets a
wrong bit, or is empty although later blocks of the same log are not. Then the server may refuse to
start, or it may not need that block any more, but it must never start without confirmed rows.

With --emptied most cuts fall where a checkpoint empties a log: around each write of a first page of
a log that holds nothing but the header.

With --inside most cuts fall into a checkpoint of a loaded table with thousands of changed rows, from
its first page to the cut of the log. The log of the server says where that is, see PHASES.

With --epochs the cuts fall around the records and pages of one save, see CLASSES. After each one the
server starts twice, saves, and `red scrub-paged` looks for a page with two owners or with none. Some
cuts in front of a lost begin are followed by a second recording from there, whose saves use the same
number again. With --old a third of the folders are first opened by that older version.

With --vectors the clients also add, change and delete vectors. After each start every vector has to be
there like a row, and an exact search with its values has to find it at distance 0.

Needs Linux, root without a password and the module `dm-log-writes`.
"""
import argparse, collections, copy, importlib.util, json, os, pathlib, random, shutil, signal, struct, subprocess, sys, threading, time

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
spec.loader.exec_module(crash)
Options = collections.namedtuple("Options", "binary env preload")
Entry = collections.namedtuple("Entry", "sector count flags mark at")

CLIENTS, SPAN, SECTOR = 32, 10_000_000, 512
MAGIC, FLUSH, FUA, DISCARD, MARK = 0x6A736677736872, 1, 2, 4, 8
SETUP = [
    "CREATE TABLE item (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, ver INTEGER NOT NULL, v INTEGER NOT NULL, note TEXT NOT NULL)",
    "CREATE INDEX item_owner ON item (owner) USING BTREE",
    "CREATE VECTOR zeros DIM 1024 METRIC l2",
]
# What a line of the server's log says about the disk from there on. A server without slices has only
# the calls of /checkpoint around its writes.
PHASES = {"a pass of slices begins": "slices", "the slices of a delta end": "pages",
          "checkpoint wrote its pages while writers ran": "outside"}
SLICES_LOG = "RUST_LOG=info,reddb_server::storage::unified::store::checkpoint_slices=debug"
# Where a cut falls. `begin`: the write of the log with the begin of an epoch, whole, torn or lost.
# `first pages`: the first pages after it. `retire`: the replaced pages in the log. `slot`: a copy of the
# superblock; `between slots`: only one of the two is there. `trunk`: a page of the free list.
CLASSES = ("begin", "first pages", "pages", "retire", "slot", "between slots", "trunk", "finish")
RECORD, KINDS = b"RDOJ\x01", {1: "begin", 2: "reserve", 3: "retire", 4: "finish", 5: "detach"}
PAGE, FIRST_PAGE, TRUNK = 16384, 67, 5      # pages below the first one are the header and the double-write zone
ZEROS = "[" + ", ".join(["0.0"] * 1024) + "]"
EMB, DIM = "emb", 128


# --------------------------------------------------------------------------- the clients

def apply(rows, change):
    for key, row in change.items():
        if row is None:
            rows.pop(key, None)
        else:
            rows[key] = row


def values(key, ver):
    """The vector of this key in this version, exact in 32 bits."""
    rng = random.Random(f"{key}/{ver}")
    return [rng.randrange(-64, 65) / 8 for _ in range(DIM)]


def emb_name(key, row):
    return f"e{-key}/{row[0]}/{row[1]}"


class Client(threading.Thread):
    """`done` holds what each statement changes; the first `sure` of them have an answer."""

    loaded = 0      # rows of each client before it does anything else
    plain = False   # no vector collection: even an empty one loses 64 pages at a restart (B-1068)
    shrink = False  # large deletes, so that VACUUM FULL finds something to cut
    vectors = False # vectors beside the rows, their keys are negative
    back = 0        # the vector that the next statement brings back with new values

    def __init__(self, number, seed):
        super().__init__(daemon=True)
        self.c, self.rng = number, random.Random(seed)
        self.rows, self.done, self.sure, self.next, self.kinds, self.fault = {}, [], 0, 0, collections.Counter(), None

    def again(self, port, stop):
        """A thread runs once, so the state moves to a new one."""
        new = Client(self.c, self.rng.random())
        for name in ("rows", "done", "sure", "next", "kinds"):
            setattr(new, name, getattr(self, name))
        new.port, new.stop = port, stop
        return new

    def note(self, key, ver):
        size = self.rng.choice([0, 30, 100, 500]) if self.rng.random() < 0.95 else self.rng.choice([3000, 20000])
        return f"n{key}/{ver}/" + "x" * size

    def fresh(self, count, ver):
        keys = [self.c * SPAN + self.next + i for i in range(count)]
        self.next += count
        return {key: (ver, self.rng.randrange(1000), self.note(key, ver)) for key in keys}

    def vector(self, ver):
        """A new vector, one less, or a change of one. No UPDATE changes a vector and no transaction deletes
        one, so a change is a DELETE, and an INSERT of the same key as the next statement."""
        old = [key for key in self.rows if key < 0]
        if old and not self.back and self.rng.random() < 0.55:
            key = self.rng.choice(old)
            self.back = key if self.rng.random() < 0.7 else 0
            return "vector delete", [f"DELETE FROM {EMB} WHERE content = '{emb_name(key, self.rows[key])}'"], {key: None}
        key, kind, self.back = self.back, "vector changed" if self.back else "vector", 0
        if not key:
            key = -(self.c * SPAN + self.next + 1)
            self.next += 1
        row = (ver, self.rng.randrange(1000), "")
        return kind, [f"INSERT INTO {EMB} VECTOR (dense, content) VALUES ({values(key, ver)}, '{emb_name(key, row)}')"], {key: row}

    def statement(self):
        rng, ver = self.rng, len(self.done) + 1
        if self.vectors and self.rows and (self.back or rng.random() < 0.3):
            return self.vector(ver)
        choice = rng.random() if len(self.rows) > 20 else 0
        few = [3, 40, 40, 300]
        if self.loaded and len(self.rows) < self.loaded:
            choice, few = 0.4, [600]
        elif self.loaded:       # mostly changes of rows that the last checkpoint has saved
            choice, few = (0.8 if choice < 0.4 else choice), [3, 40]
        if choice < 0.45:
            change = self.fresh(1 if choice < 0.3 else rng.choice(few), ver)
            return "insert" if len(change) == 1 else "insert many", ["INSERT INTO item (id, owner, ver, v, note) VALUES " + ", ".join(
                f"({key}, {self.c}, {row[0]}, {row[1]}, '{row[2]}')" for key, row in change.items())], change
        if self.shrink and choice > 0.97 and len(self.rows) > 100:
            low = rng.randrange(500)
            gone = {key: None for key, row in self.rows.items() if key >= 0 and low <= row[1] < low + 500}
            return "delete many", [f"DELETE FROM item WHERE owner = {self.c} AND v >= {low} AND v < {low + 500}"], gone
        if choice < 0.50 and self.plain:
            choice = 0.6
        if choice < 0.50:
            key = -(self.c * SPAN + self.next + 1)
            self.next += 1
            return "vector of zeros", [f"INSERT INTO zeros VECTOR (dense, content) VALUES ({ZEROS}, 'z{-key}')"], {key: (0, 0, "")}
        mine = [key for key in self.rows if key >= 0]
        if choice < 0.75:
            key = rng.choice(mine)
            row = (ver, rng.randrange(1000), self.note(key, ver))
            return "update", [f"UPDATE item SET ver = {row[0]}, v = {row[1]}, note = '{row[2]}' WHERE id = {key}"], {key: row}
        if choice < 0.82:
            low = rng.randrange(1000)
            change = {key: (ver, self.rows[key][1], self.rows[key][2]) for key in mine if low <= self.rows[key][1] < low + 60}
            return "update many", [f"UPDATE item SET ver = {ver} WHERE owner = {self.c} AND v >= {low} AND v < {low + 60}"], change
        if choice < 0.90:
            two = rng.sample(mine, 2)
            change = {key: (ver, rng.randrange(1000), self.rows[key][2]) for key in two} | self.fresh(2, ver)
            return "transaction", ["BEGIN"] + [
                f"UPDATE item SET ver = {ver}, v = {change[key][1]} WHERE id = {key}" for key in two] + [
                f"INSERT INTO item (id, owner, ver, v, note) VALUES ({key}, {self.c}, {row[0]}, {row[1]}, '{row[2]}')"
                for key, row in change.items() if key not in two] + ["COMMIT"], change
        key = rng.choice(mine)
        return "delete", [f"DELETE FROM item WHERE id = {key}"], {key: None}

    def run(self):
        try:
            line = crash.Pg(self.port)
            while not self.stop.is_set():
                kind, texts, change = self.statement()
                self.done.append(change)
                for sql in texts:
                    answer = line.run(sql)
                    if answer.error:
                        self.fault = f"{sql[:150]}: {answer.error}"
                        return
                apply(self.rows, change)
                self.sure = len(self.done)
                self.kinds[kind] += 1
        except crash.Lost as error:
            if not self.stop.is_set():
                self.fault = f"lost: {error}"


def read(line):
    """What the server has: client -> {key: (ver, v, note)}."""
    have = [{} for _ in range(CLIENTS)]
    for key, ver, v, note in crash.must(line, "SELECT id, ver, v, note FROM item"):
        have[int(key) // SPAN][int(key)] = (int(ver), int(v), note)
    for (content,) in [] if Client.plain else crash.must(line, "SELECT content FROM zeros"):
        have[int(content[1:]) // SPAN][-int(content[1:])] = (0, 0, "")
    for (content,) in crash.must(line, f"SELECT content FROM {EMB}") if Client.vectors else []:
        key, ver, v = (int(part) for part in content[1:].split("/"))
        if -key in have[key // SPAN]:
            raise RuntimeError(f"vector {key} is there twice")
        have[key // SPAN][-key] = (ver, v, "")
    return have


def searched(server, have, rng):
    """Look for the newest vector of each client and for some others. Says what an exact search misses."""
    every = [(key, row) for rows in have for key, row in rows.items() if key < 0]
    newest = [max(((key, row) for key, row in rows.items() if key < 0), key=lambda one: one[1][0], default=None) for rows in have]
    look = {key: row for key, row in [*filter(None, newest), *rng.sample(every, min(len(every), 32))]}
    http, missed = crash.Http(server.http), []
    for key, row in look.items():
        status, text = http.post("/query", {"query": f"VECTOR SEARCH {EMB} SIMILAR TO {values(key, row[0])} MODE EXACT LIMIT 1"})
        found = []
        if status == 200:
            body = json.loads(text) if isinstance(text, (str, bytes)) else text
            found = [record["values"] for record in body["result"]["records"]]
        if [(one["content"], one["distance"]) for one in found] != [(emb_name(key, row), 0)]:
            missed.append(f"{emb_name(key, row)}: {status} {str(found or text)[:200]}")
    return missed


def fits(done, have, least):
    """The last m whose first m statements leave exactly these rows, or None and what is nearest to it."""
    rows, wrong, found = {}, set(have), None

    def look(key):
        if rows.get(key) == have.get(key):
            wrong.discard(key)
        else:
            wrong.add(key)
    def short(row):
        return row and (*row[:2], row[2][:24])
    best = (len(wrong), 0, "")
    for number in range(len(done) + 1):
        if number:
            apply(rows, done[number - 1])
            for key in done[number - 1]:
                look(key)
        if not wrong and number >= least:
            found = number
        if len(wrong) <= best[0]:
            best = (len(wrong), number, "; ".join(f"{key}: should be {short(rows.get(key))}, is {short(have.get(key))}" for key in sorted(wrong)[:3]))
    if found is not None:
        return found, None
    return None, (f"no m from {least} to {len(done)} gives these {len(have)} rows; nearest: the first {best[1]} statements, "
                  f"with {best[0]} rows different: {best[2]}")


# --------------------------------------------------------------------------- the recording

class Recording:
    def __init__(self, work, size, image=None):
        self.work, self.size, self.name = work, size, f"cuts{os.getpid()}"
        self.marks, self.blocks = [[0] * CLIENTS], {}
        self.base, self.data, self.log, self.folder = work / "base.img", work / "data.img", work / "log.img", work / "disk"
        self.folder.mkdir()
        if image:
            subprocess.run(["cp", "--sparse=always", image, self.base], check=True)
        else:
            crash.root("truncate", "-s", "4G", str(self.base))
            crash.root("chown", str(os.getuid()), str(self.base))
            # Everything is there from the start, so that the kernel doesn't write tables on its own.
            crash.root("mkfs.ext4", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0,nodiscard", str(self.base))
        subprocess.run(["cp", "--sparse=always", self.base, self.data], check=True)
        with open(self.log, "wb") as log:
            log.truncate(size)
        self.loops = [crash.root("losetup", "-f", "--show", str(path)).strip() for path in (self.data, self.log)]
        sectors = crash.root("blockdev", "--getsz", self.loops[0]).strip()
        crash.root("dmsetup", "create", self.name, "--table", f"0 {sectors} log-writes {self.loops[0]} {self.loops[1]}")
        crash.root("mount", f"/dev/mapper/{self.name}", str(self.folder))
        crash.root("chown", str(os.getuid()), str(self.folder))

    def mark(self, text):
        crash.root("dmsetup", "message", self.name, "0", "mark", text)

    def look(self):
        """Remember which block of the disk holds which block of the database file."""
        for line in crash.root("filefrag", "-b4096", "-e", str(self.folder / "db" / "data.rdb")).split("\n"):
            part = line.replace("..", ":").split(":")
            if len(part) >= 5 and part[0].strip().isdigit() and "delalloc" not in line:
                logical, last, physical = (int(p) for p in part[1:4])
                for i in range(last - logical + 1):
                    self.blocks[physical + i] = logical + i

    def end(self):
        used = crash.root("dmsetup", "status", self.name).split()
        crash.root("umount", str(self.folder))
        crash.root("dmsetup", "remove", self.name)
        for loop in self.loops:
            crash.root("losetup", "-d", loop)
        self.data.unlink()
        return " ".join(used)

    def entries(self):
        found = []
        with open(self.log, "rb") as log:
            magic, version, count, sector = struct.unpack("<QQQI", log.read(28))
            if magic != MAGIC or sector != SECTOR:
                raise RuntimeError(f"unknown recording: {magic:x}, version {version}, blocks of {sector} bytes")
            at = SECTOR
            for _ in range(count):
                log.seek(at)
                head = log.read(SECTOR)
                start, size, flags, extra = struct.unpack("<QQQQ", head[:32])
                found.append(Entry(start, size, flags, head[32:32 + extra].decode() if flags & MARK else None, at + SECTOR))
                at += SECTOR + (0 if flags & DISCARD else size * SECTOR)
        return found


class Player:
    """The disk at one moment. Moments must come in order: `solid` only moves forward."""

    def __init__(self, recording, entries, rng):
        self.r, self.entries, self.rng, self.solid, self.at = recording, entries, rng, recording.base, 0
        self.log = open(recording.log, "rb")

    def write(self, image, entry, unit=None):
        """With a unit, only some pieces of that size arrive. Returns how many didn't."""
        if entry.flags & DISCARD or not entry.count:
            return 0
        self.log.seek(entry.at)
        data = self.log.read(entry.count * SECTOR)
        if unit is None:
            image.seek(entry.sector * SECTOR)
            image.write(data)
            return 0
        share, missing = self.rng.choice([0.1, 0.5, 0.9]), 0
        for at in range(0, len(data), unit):
            if self.rng.random() < share:
                image.seek(entry.sector * SECTOR + at)
                image.write(data[at:at + unit])
            else:
                missing += 1
        return missing

    def damage(self, target, folder):
        """Change one written block of a log. Returns what was done, or None if there is no such block."""
        def ask(request):
            return subprocess.run(["debugfs", "-R", request, str(target)], capture_output=True, text=True).stdout
        logs = [name for name in ask(f"ls -p {folder}").split("/") if "-uwal" in name]
        place = {}
        for name in logs:
            for number, block in enumerate(int(b) for b in ask(f"blocks {folder}/{name}").split()):
                if block:
                    place[block] = (name, number)
        written, last = {}, {}
        for number in range(self.at - 1, -1, -1):
            entry = self.entries[number]
            if entry.flags & (MARK | DISCARD) or not entry.count or entry.sector // 8 not in place:
                continue
            for sector in range(entry.sector, entry.sector + entry.count):
                name, block = place.get(sector // 8, (None, 0))
                if name:
                    at = block * 8 + sector % 8
                    written.setdefault(sector, (name, at))
                    last[name] = max(last.get(name, 0), at)
            if len(written) > 4000:
                break
        with open(target, "r+b") as image:
            recent = list(written)[:self.rng.choice([8, 64, 4000])]     # what is far from the end is often no longer needed
            for sector in self.rng.sample(recent, min(len(recent), 200)):
                name, at = written[sector]
                image.seek(sector * SECTOR)
                old = bytearray(image.read(SECTOR))
                if not any(old):
                    continue
                later = [s for s, (n, a) in written.items() if n == name and at + 64 < a]
                how = self.rng.choice(["bit", "empty"]) if any(self.filled(image, s) for s in later[:50]) else "bit"
                if how == "empty":
                    old = bytes(SECTOR)
                else:
                    byte = self.rng.choice([i for i, value in enumerate(old) if value])
                    old[byte] ^= 1 << self.rng.randrange(8)
                image.seek(sector * SECTOR)
                image.write(old)
                return {"damage": how, "log": name, "block": at, "of": last[name]}
        return None

    @staticmethod
    def filled(image, sector):
        image.seek(sector * SECTOR)
        return any(image.read(SECTOR))

    def cut(self, last_flush, moment, unit, target, how_all=None):
        with open(self.solid, "r+b") as image:
            for entry in self.entries[self.at:last_flush + 1]:
                self.write(image, entry)
        self.at = max(self.at, last_flush + 1)
        subprocess.run(["cp", "--sparse=always", self.solid, target], check=True)
        parts = collections.Counter()
        with open(target, "r+b") as image:
            for entry in self.entries[last_flush + 1:moment]:
                if entry.flags & (MARK | DISCARD) or not entry.count:
                    continue
                how = "whole" if entry.flags & FUA else how_all or self.rng.choice(["whole", "nothing", "torn", "torn"])
                if how == "torn" and entry.count * SECTOR <= unit:
                    how = self.rng.choice(["whole", "nothing"])
                if how != "nothing":
                    self.write(image, entry, unit if how == "torn" else None)
                parts[how] += 1
        return dict(parts)


# --------------------------------------------------------------------------- the check

class Main:
    def __init__(self, o):
        self.o, self.rng = o, random.Random(o.seed)
        self.work = pathlib.Path(o.dir).resolve() / f"cuts-{o.seed}"
        self.work.mkdir(parents=True)
        self.options = Options(str(pathlib.Path(o.binary).resolve()), o.env, None)
        self.bad = ("wrong rows",) if o.damage else ("refuses to start", "wrong rows")
        self.kept, self.kept_nobody, self.where, self.vectors_seen = 0, 0, [], 0

    def marking(self, recording, clients, stop):
        """What has an answer now is on the disk at the mark that follows."""
        while not stop.is_set():
            recording.marks.append([client.sure for client in clients])
            recording.mark(str(len(recording.marks) - 1))
            time.sleep(0.002)

    @staticmethod
    def phases(recording, server, stop):
        """Mark what the server's log says about its checkpoints."""
        with open(server.log, "rb") as log:
            log.seek(server.started_at)
            rest = b""
            while not stop.is_set():
                new = log.read()
                if not new:
                    time.sleep(0.001)
                    continue
                *lines, rest = (rest + new).split(b"\n")
                for line in lines:
                    for text, phase in PHASES.items():
                        if text.encode() in line:
                            recording.mark(f"phase:{phase}")

    def save(self, recording, server, number):
        """An ordinary save, or with --vacuum every second time one that makes the file shorter."""
        if self.o.epochs:
            recording.look()
        if self.o.vacuum and number % 2:
            line = crash.Pg(server.pg)
            answer = line.run("VACUUM FULL")
            print("VACUUM FULL:", str(answer.error or answer.rows)[-160:], flush=True)
            line.close()
        else:
            status, text = crash.Http(server.http).post("/checkpoint", {})
            if status != 200 and self.o.epochs:
                raise RuntimeError(f"a save was refused: {status} {str(text)[:300]}")
        if self.o.epochs:
            recording.look()

    def record(self, work=None, image=None, before=None):
        """With an image, go on from that disk: `before` holds the clients as they were at that moment."""
        work, parts = work or self.work, 1 if image else self.o.parts
        recording = Recording(work, self.o.log_gb << 30, image)
        server = crash.Server(self.options, recording.folder / ("other" if image else "db"), work, "recorded")
        server.folder = recording.folder / "db"
        clients = before or [Client(c, f"{self.o.seed}/{c}") for c in range(CLIENTS)]
        saves = 0
        for part in range(parts):
            server.launch()
            line = server.wait_ready()
            if image:
                recording.mark("ready")
                for client, have in zip(clients, read(line)):
                    number, why = fits(client.done, have, 0)
                    if number is None:
                        raise RuntimeError(f"the second recording, client {client.c}: {why}")
                    del client.done[number:]
                    client.rows, client.sure = have, number
                recording.marks[0] = [0 if self.o.no_floor else client.sure for client in clients]
            elif part == 0:
                for sql in SETUP[:2] if Client.plain else SETUP:
                    crash.must(line, sql)
                if Client.vectors:
                    crash.must(line, f"CREATE VECTOR {EMB} DIM {DIM} METRIC l2")
                recording.mark("ready")
            else:       # the statement without an answer: is it there or not?
                recording.mark(f"started-{part}")
                gone = {}
                for client, have in zip(clients, read(line)):
                    number, why = fits(client.done, have, 0 if self.o.no_floor else client.sure)
                    if number is None:
                        raise RuntimeError(f"after kill {part} without a power cut, client {client.c}: {why}")
                    if number < client.sure:
                        gone[client.c] = f"{client.sure} -> {number}"
                    del client.done[number:]
                    client.rows, client.sure = have, number
                print(f"after kill {part}: statements with an answer that are gone, per client: {gone}", flush=True)
            stop = threading.Event()
            clients = [client.again(server.pg, stop) for client in clients]
            marker = threading.Thread(target=self.marking, args=(recording, clients, stop))
            reader = threading.Thread(target=self.phases, args=(recording, server, stop), daemon=True)
            for thread in [*clients, marker, *([reader] if self.o.inside else [])]:
                thread.start()
            end = time.monotonic() + (6 if image else self.o.seconds / self.o.parts)
            while time.monotonic() < end:
                time.sleep(min(0.7 if self.o.emptied else 1.5 if self.o.epochs else 4, max(0.1, end - time.monotonic())))
                if (part % 2 == 0 or self.o.emptied or self.o.inside or self.o.epochs) and time.monotonic() < end:
                    if self.o.inside:
                        recording.mark("call:begin")
                    self.save(recording, server, saves)
                    saves += 1
                    if self.o.inside:
                        recording.mark("call:end")
            stop.set()
            server.end()
            for thread in [*clients, marker]:
                thread.join(30)
            recording.mark(f"killed-{part + 1}")
            if not self.o.epochs:
                shutil.copytree(server.folder, self.work / f"killed{part + 1}", ignore_dangling_symlinks=True)
            faults = [client.fault for client in clients if client.fault and "lost" not in client.fault]
            if faults:
                raise RuntimeError(f"a client was refused: {faults[:3]}")
        if self.o.inside:
            log = crash.COLOR.sub("", server.log.read_text(errors="replace"))
            print("lines in the server's log:", {text: log.count(text) for text in [
                *PHASES, "a delta went into its base in slices", "the slices of a delta end early"]}, flush=True)
        print("recorded:", recording.end(), flush=True)
        kinds = sum((client.kinds for client in clients), collections.Counter())
        print(f"{sum(client.sure for client in clients)} statements with an answer: {dict(kinds)}", flush=True)
        return recording, clients

    @staticmethod
    def content(log, blocks, entry):
        """What one write holds: records of the log by kind with their epochs, and pages of the file."""
        log.seek(entry.at)
        data, found, epochs = log.read(entry.count * SECTOR), set(), {}
        at = data.find(RECORD)
        while at >= 0 and at + 32 <= len(data):
            kind, epoch = KINDS.get(data[at + 5]), int.from_bytes(data[at + 8:at + 16], "little")
            if kind and data[at + 6:at + 8] == b"\0\0" and data[at + 20:at + 28] == bytes(8):
                found.add(kind)
                epochs.setdefault(kind, []).append(epoch)
            at = data.find(RECORD, at + 5)
        for at in range(0, len(data), 4096):
            block = blocks.get(entry.sector // 8 + at // 4096)
            if block is None:
                continue
            if block < 2:
                found.add(f"slot {block}")
            elif block // (PAGE // 4096) >= FIRST_PAGE and block % (PAGE // 4096) == 0:
                found.add("trunk" if data[at] == TRUNK else "page")
        return found, epochs

    def classes(self, recording, entries, groups):
        """class -> groups, and the begin of the epoch that each group with a begin holds."""
        by, begun, state = collections.defaultdict(list), {}, "none"
        with open(recording.log, "rb") as log:
            for group in groups:
                holds = set()
                for entry in entries[group[0] + 1:group[1]]:
                    if entry.flags & (MARK | DISCARD) or not entry.count:
                        continue
                    found, epochs = self.content(log, recording.blocks, entry)
                    holds |= found
                    if "begin" in epochs:
                        begun[group[0]] = max(epochs["begin"])
                slots = {h for h in holds if h.startswith("slot")}
                if state == "slot" and not slots:
                    by["between slots"].append(group)
                if "begin" in holds:
                    by["begin"].append(group)
                    state = "begun"
                elif state == "begun" and holds & {"page", "trunk"}:
                    by["first pages"].append(group)
                    state = "pages"
                elif state == "pages" and "page" in holds:
                    by["pages"].append(group)
                if "retire" in holds and "begin" not in holds:
                    by["retire"].append(group)
                if "trunk" in holds:
                    by["trunk"].append(group)
                if slots and state != "none":
                    # The first of the two copies, then the second.
                    by["slot"].append(group)
                    state = "pages" if state == "slot" else "slot"
                if "finish" in holds:
                    by["finish"].append(group)
                    state = "none"
        return by, begun

    @staticmethod
    def empties(recording, entry):
        """Whether this writes the first page of a log with a header and no record."""
        if entry.flags & (MARK | DISCARD) or not entry.count:
            return False
        with open(recording.log, "rb") as log:
            log.seek(entry.at)
            page = log.read(min(entry.count * SECTOR, 4096))
        return page[:4] == b"RDBW" and not any(page[8:])

    @staticmethod
    def groups(entries):
        """(last flush, next flush, blocks) of everything written between two flushes."""
        ready = next(i for i, entry in enumerate(entries) if entry.mark == "ready")
        groups, begin = [], None
        for i, entry in enumerate(entries):
            if entry.flags & FLUSH:
                if begin is not None and begin > ready and i > begin + 1:
                    writes = [e for e in entries[begin + 1:i] if e.count and not e.flags & (MARK | DISCARD)]
                    if writes:
                        groups.append((begin, i, sum(e.count for e in writes)))
                begin = i
        return groups

    def moments(self, recording, entries, count=None):
        """(last flush, moment): half anywhere, half between the blocks of the larger waves."""
        groups = self.groups(entries)
        large = [group for group in groups if group[2] > 1]
        print("kills and starts:", {e.mark: i for i, e in enumerate(entries) if e.mark and "-" in e.mark}, flush=True)
        print(f"{len(entries)} entries, {len(groups)} groups of writes between two flushes, {len(large)} with more than one block", flush=True)
        if self.o.emptied:
            aimed = [group for group in groups if any(self.empties(recording, e) for e in entries[group[0] + 1:group[1]])]
            print(f"{len(aimed)} groups empty a log. The first ones, with what follows up to the next flush but one:", flush=True)
            for begin, end, _ in aimed[:3]:
                after = next((i for i in range(end + 1, len(entries)) if entries[i].flags & FLUSH), end)
                print("  ", [("header " if self.empties(recording, e) else "") + f"{e.sector}+{e.count}" + (" flush" if e.flags & FLUSH else "")
                             + (" fua" if e.flags & FUA else "") for e in entries[begin:after + 1] if not e.flags & (MARK | DISCARD)][:40], flush=True)
            if not aimed:
                raise RuntimeError("no checkpoint emptied a log while the server was recorded")
            large = aimed
        if self.o.epochs:
            by, begun = self.classes(recording, entries, groups)
            print("groups by class:", {name: len(by[name]) for name in CLASSES}, "epochs begun:", sorted(begun.values()), flush=True)
            aimed = [name for name in CLASSES if by[name]]
            if "begin" not in aimed or "slot" not in aimed or not {"first pages", "pages"} & set(aimed):
                raise RuntimeError("the classes of a save were not found in the recording")
            some = []
            for n in range(count or self.o.cuts):
                name = aimed[n % len(aimed)]
                begin, end, _ = self.rng.choice(by[name])
                # Nothing of the group, all of it, or a part, also torn.
                how = ("nothing", "whole", None, None)[n // len(aimed) % 4]
                moment = begin + 1 if how == "nothing" else end if how == "whole" or self.rng.random() < 0.5 else self.rng.randrange(begin + 2, end + 1)
                some.append((begin, moment, name, how, begun.get(begin)))
            return sorted(some, key=lambda cut: cut[:2])
        if self.o.inside:
            now, called = "outside", False
            for i, entry in enumerate(entries):
                mark = entry.mark or ""
                if mark.startswith("phase:"):
                    now = mark[6:]
                elif mark.startswith("call:"):
                    called = mark == "call:begin"
                elif mark.startswith("killed-"):
                    now, called = "outside", False
                self.where.append(now if now != "outside" else "call" if called else "outside")
            by = collections.defaultdict(list)
            for group in groups:
                by[self.where[group[0]]].append(group)
            print("groups by phase:", {phase: len(found) for phase, found in by.items()}, flush=True)
            # The larger waves: a page has 16 KB, and only a torn one is of interest here.
            aimed = [sorted(by[phase], key=lambda group: -group[2])[:max(50, len(by[phase]) // 2)]
                     for phase in ("slices", "pages", "call") if by[phase]]
            if not aimed:
                raise RuntimeError("no checkpoint while the server was recorded")
            some = [self.rng.choice(groups if n % 8 == 7 else aimed[n % len(aimed)]) for n in range(self.o.cuts)]
            return sorted((begin, end if self.rng.random() < 0.5 else self.rng.randrange(begin + 2, end + 1)) for begin, end, _ in some)
        some = [self.rng.choice(groups if n % 4 == 3 or n % 2 and not self.o.emptied else large) for n in range(self.o.cuts)]
        return sorted((begin, end if self.rng.random() < 0.6 else self.rng.randrange(begin + 2, end + 1)) for begin, end, _ in some)

    def keep(self, folder, logs):
        self.kept += 1
        if self.kept <= 3:
            shutil.copytree(folder, logs / "db", ignore_dangling_symlinks=True)

    def opened(self, options, folder, logs, clients, least, name):
        """Start a server on this folder and compare all rows. Returns (server, result, why)."""
        server = crash.Server(options, logs / f"other-{name}", logs, name)
        server.folder = folder / "db"
        try:
            server.launch()
            line = server.wait_ready()
        except RuntimeError as error:
            return server, "refuses to start", f"{name}: {str(error)[-700:]}"
        wrong, held = [], read(line)
        for client, have in zip(clients, held):
            m, why = fits(client.done, have, least[client.c])
            if m is None:
                wrong.append(f"client {client.c}: {why}")
        if Client.vectors:
            self.vectors_seen = max(self.vectors_seen, sum(key < 0 for rows in held for key in rows))
            wrong += [f"the search misses {one}" for one in searched(server, held, self.rng)]
        line.close()
        return server, "wrong rows" if wrong else "ok", f"{name}: " + "; ".join(wrong)[:900]

    def all_of_it(self, number, folder, logs, clients, least, found):
        """Two starts, with --old a third of them behind the older version, a save and the check of the file."""
        starts = [("first", self.options), ("second", self.options)]
        if self.o.old and number % 3 == 0:
            starts.insert(0, ("old", self.options._replace(binary=str(pathlib.Path(self.o.old).resolve()))))
        found["starts"] = [name for name, _ in starts]
        for name, options in starts:
            server, result, why = self.opened(options, folder, logs, clients, least, name)
            how = signal.SIGKILL
            try:
                if result != "ok":
                    self.keep(server.folder, logs)
                    return found | {"result": result, "why": why}
                if name == "second":
                    status, text = crash.Http(server.http).post("/checkpoint", {})
                    if status != 200:
                        self.keep(server.folder, logs)
                        return found | {"result": "no save", "why": str(text)[:700]}
                    how = signal.SIGTERM  # scrub-paged reads only a file that was closed
            finally:
                server.end(how)
        done = subprocess.run([self.options.binary, "scrub-paged", "--source", str(folder / "db" / "data.rdb"), "--json"],
                              capture_output=True, text=True, stdin=subprocess.DEVNULL)
        try:
            said = json.loads(done.stdout)["data"]
            findings, nobody = said["findings"], said["unclassified_pages"]
        except (ValueError, KeyError, TypeError):
            self.keep(folder / "db", logs)
            return found | {"result": "scrub refused", "why": (done.stdout + done.stderr)[-700:]}
        if findings:
            self.keep(folder / "db", logs)
            return found | {"result": "damaged file", "why": str(findings)[:900]}
        if nobody and self.kept_nobody < 4:
            self.kept_nobody += 1
            shutil.copytree(folder / "db", logs / "db", ignore_dangling_symlinks=True)
        return found | {"result": "pages of nobody" if nobody else "ok", "pages of nobody": nobody}

    def one(self, number, player, begin, moment, clients, folder, target, how=None):
        unit = self.rng.choice([512, 4096])
        parts = player.cut(begin, begin + 1 if self.o.damage else moment, unit, target, how)
        if self.o.damage:
            # debugfs doesn't read the journal of the file system. Mounting it once brings all of it to its place.
            crash.root("mount", "-o", "loop", str(target), str(folder))
            crash.root("umount", str(folder))
            parts = player.damage(target, "/db")
            if parts is None:
                return {"cut": number, "after entry": begin, "result": "nothing damaged"}
        seen = next((int(e.mark) for e in reversed(player.entries[:begin + 1]) if e.mark and e.mark.isdigit()), 0)
        least = [0] * CLIENTS if self.o.no_floor else player.r.marks[seen]
        found = {"cut": number, "after entry": begin, "to": moment, "pieces of": unit, "writes": parts, "answers before": sum(least)}
        logs = player.r.work / f"cut{number}"
        logs.mkdir()
        try:
            crash.root("mount", "-o", "loop", str(target), str(folder))
        except RuntimeError as error:
            return found | {"result": "file system", "why": str(error)}
        if self.o.epochs:
            try:
                return self.all_of_it(number, folder, logs, clients, least, found)
            finally:
                crash.root("umount", str(folder))
        server = None
        try:
            server = crash.Server(self.options, folder / f"other{number}", logs)
            server.folder = folder / "db"
            began = time.monotonic()
            try:
                server.launch()
                line = server.wait_ready()
            except RuntimeError as error:
                if not self.o.damage:
                    self.keep(server.folder, logs)
                return found | {"result": "refuses to start", "why": str(error)[-700:]}
            found["start, s"] = round(time.monotonic() - began, 2)
            wrong = []
            for client, have in zip(clients, read(line)):
                m, why = fits(client.done, have, least[client.c])
                if m is None:
                    wrong.append(f"client {client.c}: {why}")
            said = [l for l in crash.COLOR.sub("", server.log.read_text(errors="replace")).split("\n") if (" WARN " in l or " ERROR " in l) and "trust authentication" not in l]
            if said:
                found["log"] = said[0][:300]
            if wrong:
                self.keep(server.folder, logs)
                return found | {"result": "wrong rows", "why": "; ".join(wrong)[:900]}
            return found | {"result": "ok"}
        finally:
            if server:
                server.end()
            crash.root("umount", str(folder))

    def epochs(self, recording, clients, folder, target, again=True):
        """The aimed cuts of one recording, then those of the recordings that go on behind a lost begin."""
        player, results, second = Player(recording, recording.entries(), self.rng), [], []
        cuts = self.moments(recording, player.entries, None if again else self.o.again_cuts)
        for number, (begin, moment, name, how, epoch) in enumerate(cuts):
            if time.monotonic() > self.limit or sum(f["result"] in self.bad for f in results) >= self.o.enough:
                print(f"stopped after {number} of {len(cuts)} cuts", flush=True)
                break
            found = self.one(number, player, begin, moment, clients, folder, target, how) | {"class": name, "arrived": how or "a part"}
            if again and name == "begin" and how == "nothing" and found["result"] == "ok" and len(second) < self.o.again:
                image = self.work / f"again{len(second)}.img"
                player.cut(begin, begin + 1, 512, image)
                second.append((image, epoch))
            results.append(found)
            if found["result"] != "ok":
                print("!!", json.dumps(found)[:1300], flush=True)
            elif number % 25 == 0:
                print(json.dumps(found)[:500], flush=True)
        for path in (recording.base, recording.log):
            path.unlink(missing_ok=True)
        for number, (image, epoch) in enumerate(second):
            if time.monotonic() > self.limit:
                break
            work = self.work / f"again{number}"
            work.mkdir()
            before = [copy.copy(client) for client in clients]
            for client in before:
                client.done, client.rows = list(client.done), dict(client.rows)
            print(f"-- recording {number + 1} behind the lost begin of epoch {epoch}", flush=True)
            next_one, before = self.record(work, image, before)
            image.unlink()
            entries = next_one.entries()
            _, begun = self.classes(next_one, entries, self.groups(entries))
            print(f"   the lost number {epoch} is used again: {epoch in begun.values()}", flush=True)
            self.used_again += epoch in begun.values()
            results += [found | {"again": number} for found in self.epochs(next_one, before, folder, target, again=False)]
        return results

    def run_epochs(self):
        recording, clients = self.record()
        folder, target = self.work / "after", self.work / "cut.img"
        folder.mkdir()
        self.bad = ("refuses to start", "wrong rows", "no save", "damaged file", "scrub refused", "file system")
        self.limit, self.used_again = time.monotonic() + self.o.minutes * 60, 0
        results = self.epochs(recording, clients, folder, target)
        target.unlink(missing_ok=True)
        (self.work / "result.json").write_text(json.dumps(results, indent=1))
        by = collections.Counter((f["class"], f["arrived"], "again" if "again" in f else "", f["result"]) for f in results)
        for key, count in sorted(by.items()):
            print(f"{count:5} ", " | ".join(key), flush=True)
        tally = collections.Counter(f["result"] for f in results)
        print("cuts opened by the older version first:", sum(f.get("starts", [""])[0] == "old" for f in results),
              "- second recordings with the same number again:", self.used_again)
        if Client.vectors:
            print("most vectors after a start:", self.vectors_seen)
            if not self.vectors_seen:
                return 1
        print("RESULT:", dict(tally), f"seed {self.o.seed}", flush=True)
        bad = sum(tally[b] for b in self.bad)
        if self.o.must_find:
            return 0 if bad else 1
        return 1 if bad or not tally["ok"] else 0

    def run(self):
        if self.o.epochs:
            return self.run_epochs()
        recording, clients = self.record()
        entries = recording.entries()
        player = Player(recording, entries, self.rng)
        folder, target = self.work / "after", self.work / "cut.img"
        folder.mkdir()
        results, tally, words, phases = [], collections.Counter(), collections.Counter(), collections.Counter()
        limit = time.monotonic() + self.o.minutes * 60
        for number, (begin, moment) in enumerate(self.moments(recording, entries)):
            found = self.one(number, player, begin, moment, clients, folder, target)
            results.append(found)
            tally[found["result"]] += 1
            if self.where:
                found["phase"] = self.where[begin]
                phases[f"{found['phase']}: {found['result']}"] += 1
            words[found.get("log", "")[28:110]] += 1
            if found["result"] in self.bad or found["result"] == "file system":
                print("!!", json.dumps(found)[:1100], flush=True)
            elif number % 25 == 0:
                print(json.dumps(found)[:500], flush=True)
            if sum(tally[b] for b in self.bad) >= self.o.enough or time.monotonic() > limit:
                print(f"stopped after {number + 1} cuts", flush=True)
                break
        for path in (recording.base, recording.log, target):
            path.unlink(missing_ok=True)
        (self.work / "result.json").write_text(json.dumps(results, indent=1))
        print("first warning after a start:", dict(words.most_common(8)))
        if self.where:
            print("cuts by phase:", dict(phases), flush=True)
        print("RESULT:", dict(tally), f"seed {self.o.seed}", flush=True)
        bad = sum(tally[b] for b in self.bad)
        if self.o.must_find:
            print("found, as it must" if bad else "NOT AS EXPECTED: nothing found")
            return 0 if bad else 1
        if self.o.damage:
            print("damage:", dict(collections.Counter((f["writes"]["damage"], f["result"]) for f in results if f.get("writes"))))
            return 1 if bad or tally["nothing damaged"] * 2 > len(results) else 0
        return 1 if bad or not tally["ok"] else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--dir", default="out")
    parser.add_argument("--cuts", type=int, default=150)
    parser.add_argument("--seconds", type=int, default=40, help="how long the server is recorded")
    parser.add_argument("--parts", type=int, default=3, help="the server is killed and started again between them")
    parser.add_argument("--minutes", type=int, default=60, help="no new cut after that")
    parser.add_argument("--log-gb", type=int, default=40, help="size of the sparse file for the recording")
    parser.add_argument("--enough", type=int, default=12, help="stop after so many bad cuts")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--env", action="append", default=[])
    parser.add_argument("--no-floor", action="store_true", help="for a server that confirms before the flush")
    parser.add_argument("--must-find", action="store_true")
    parser.add_argument("--damage", action="store_true", help="damage the log instead of cutting the power inside a write")
    parser.add_argument("--emptied", action="store_true", help="cut the power where a checkpoint empties a log")
    parser.add_argument("--inside", action="store_true", help="cut the power inside a checkpoint of many changed rows")
    parser.add_argument("--epochs", action="store_true", help="cut the power around the records and pages of a save")
    parser.add_argument("--vacuum", action="store_true", help="with --epochs: every second save is a VACUUM FULL")
    parser.add_argument("--vectors", action="store_true", help="with --epochs: vectors beside the rows")
    parser.add_argument("--old", default="", help="with --epochs: an older version that opens a third of the folders first")
    parser.add_argument("--again", type=int, default=3, help="with --epochs: recordings that go on behind a lost begin")
    parser.add_argument("--again-cuts", type=int, default=32, help="cuts in each of them")
    options = parser.parse_args()
    if options.epochs:
        Client.plain, Client.shrink, Client.loaded = True, options.vacuum, 300
        Client.vectors = options.vectors
    if options.inside:
        options.env.append(SLICES_LOG)
        Client.loaded = 1200
    options.seed = options.seed if options.seed is not None else random.randrange(1 << 30)
    sys.exit(Main(options).run())
