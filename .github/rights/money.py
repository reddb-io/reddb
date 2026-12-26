"""money.py RED ROUNDS SEED: transactions move money between two tables, kill -9 at any moment, then two starts with copies of the folder.

One start gets one core, the other all cores. Both must show the same rows in every table, the sum must be the same as at the
beginning, and every confirmed transfer must be there as a whole. A third client drops and creates a table with the same name all
the time, so that rows of the old one could show up in the new one. Made-up data."""
import os, random, shutil, signal, socket, struct, subprocess, sys, threading, time, json, urllib.request

RED, ROUNDS, SEED = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
PORT, WORK, COPY = 16100, os.path.abspath("money"), os.path.abspath("money-copy")
CLIENTS, KEYS, EACH = 8, 50, 1000
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"RUST_LOG": "info", "REDDB_MEMORY_BUDGET": str(512 * 1024 * 1024)}
dice = random.Random(SEED)


class Lost(Exception):
    pass


class Pg:
    def __init__(self):
        try:
            self.socket = socket.create_connection(("127.0.0.1", PORT + 3), timeout=120)
            self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.reader = self.socket.makefile("rb")
            body = struct.pack("!I", 196608) + b"user\0reddb\0database\0reddb\0\0"
            self.socket.sendall(struct.pack("!I", len(body) + 4) + body)
            while self.message()[0] != b"Z":
                pass
        except OSError as error:
            raise Lost(str(error))

    def message(self):
        head = self.reader.read(5)
        if len(head) < 5:
            raise Lost("end")
        size = struct.unpack("!I", head[1:])[0] - 4
        data = self.reader.read(size)
        if len(data) < size:
            raise Lost("end")
        return head[:1], data

    def run(self, sql):
        rows, error = [], None
        try:
            self.socket.sendall(b"Q" + struct.pack("!I", len(sql.encode()) + 5) + sql.encode() + b"\0")
            while True:
                kind, data = self.message()
                if kind == b"D":
                    rows.append(self.row(data))
                elif kind == b"E":
                    error = data
                elif kind == b"Z":
                    break
        except OSError as failure:
            raise Lost(str(failure))
        if error:
            raise RuntimeError(f"REFUSED {sql[:100]}: {error[:300]}")
        return rows

    @staticmethod
    def row(data):
        at, row = 2, []
        for _ in range(struct.unpack("!H", data[:2])[0]):
            size = struct.unpack("!i", data[at:at + 4])[0]
            at += 4
            row.append(None if size < 0 else data[at:at + size].decode())
            at += max(size, 0)
        return tuple(row)


def start(folder, cores=None):
    log = open(folder + "/log", "ab")
    process = subprocess.Popen([*(["taskset", "-c", cores] if cores else []), RED, "server", f"--path={folder}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}", "--pg-bind", f"127.0.0.1:{PORT + 3}"], env=ENV, stdout=log, stderr=log, cwd=folder)
    began, why = time.time(), ""
    while time.time() - began < 180 and process.poll() is None:
        try:
            Pg().run("SELECT 1")
            return process, round(time.time() - began, 2)
        except (Lost, RuntimeError) as error:
            why = str(error)
            time.sleep(.05)
    raise SystemExit(f"FAILED the server does not start: {why}\n" + open(folder + "/log", errors="replace").read()[-3000:])


def content():
    line, found = Pg(), {}
    for name in ("one", "two", "moves", "again"):
        try:
            rows = line.run(f"SELECT * FROM {name}")
        except RuntimeError as error:
            if name != "again":
                raise
            rows = ["not there " + str("not" in str(error).lower())]
        found[name] = sorted(rows)
    return found


shutil.rmtree(WORK, True)
os.makedirs(WORK)
process, _ = start(WORK)
line = Pg()
for name in ("one", "two"):
    line.run(f"CREATE TABLE {name} (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL, note TEXT NOT NULL)")
    line.run(f"INSERT INTO {name} (id, amount, note) VALUES " + ",".join(f"({k}, {EACH}, 'start')" for k in range(CLIENTS * KEYS)))
line.run("CREATE TABLE moves (id BIGINT PRIMARY KEY, client BIGINT NOT NULL, a BIGINT NOT NULL, b BIGINT NOT NULL, x BIGINT NOT NULL, note TEXT NOT NULL)")
line.run("CREATE TABLE again (id BIGINT PRIMARY KEY, turn BIGINT NOT NULL)")
money = {(name, k): EACH for name in ("one", "two") for k in range(CLIENTS * KEYS)}
next_move, moves, all_moves, turns, starts, open_seen = [c * 10**9 for c in range(CLIENTS)], set(), 0, 0, [], 0
for round_ in range(ROUNDS):
    stop, open_, broken = threading.Event(), {}, []
    turn_open = []

    def transfers(c):
        rng = random.Random(SEED * 1000 + round_ * 10 + c)
        try:
            line = Pg()
            while not stop.is_set():
                a, b, x = c * KEYS + rng.randrange(KEYS), c * KEYS + rng.randrange(KEYS), rng.randrange(-50, 50)
                key = next_move[c]
                next_move[c] += 1
                texts = ["BEGIN", f"UPDATE one SET amount = amount - {x}, note = 'm{key}' WHERE id = {a}", f"UPDATE two SET amount = amount + {x}, note = 'm{key}' WHERE id = {b}",
                         f"INSERT INTO moves (id, client, a, b, x, note) VALUES ({key}, {c}, {a}, {b}, {x}, '{'x' * rng.randrange(400)}')", "COMMIT"]
                rolled_back = rng.random() < .1
                if rolled_back:
                    texts[-1] = "ROLLBACK"
                else:
                    open_[c] = (key, a, b, x)
                for text in texts:
                    line.run(text)
                if not rolled_back:
                    del open_[c]
                    money["one", a] -= x
                    money["two", b] += x
                    moves.add(key)
        except Lost:
            pass
        except Exception as error:
            broken.append(repr(error)[:400])

    def same_name():
        global turns
        try:
            line = Pg()
            while not stop.is_set():
                turn_open[:] = [turns + 1]
                line.run("DROP TABLE IF EXISTS again")
                line.run("CREATE TABLE again (id BIGINT PRIMARY KEY, turn BIGINT NOT NULL)")
                line.run("INSERT INTO again (id, turn) VALUES " + ",".join(f"({k}, {turns + 1})" for k in range(turns % 7, 60)))
                line.run(f"DELETE FROM again WHERE id < {turns % 11}")
                turns += 1
                time.sleep(.02)
        except Lost:
            pass
        except Exception as error:
            broken.append(repr(error)[:400])

    threads = [threading.Thread(target=transfers, args=(c,)) for c in range(CLIENTS)] + [threading.Thread(target=same_name)]
    [t.start() for t in threads]
    wait = .3 + dice.random() ** 2 * 12
    if round_ % 3 == 1:
        time.sleep(wait / 2)
        urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{PORT}/checkpoint", b"{}", {"content-type": "application/json"}), timeout=120).read()
    time.sleep(wait)
    process.send_signal(signal.SIGKILL)
    process.wait()
    stop.set()
    [t.join() for t in threads]
    problems = list(broken)
    open_seen += len(open_)
    seen, took = [], []
    for cores in ("0", None):
        shutil.rmtree(COPY, True)
        shutil.copytree(WORK, COPY)
        other, seconds = start(COPY, cores)
        seen.append(content())
        took.append(seconds)
        other.send_signal(signal.SIGKILL)
        other.wait()
    starts.append(took)
    for name in seen[0]:
        if seen[0][name] != seen[1][name]:
            problems.append(f"{name} is different on one core and on all: {sorted(set(seen[0][name]) ^ set(seen[1][name]))[:4]}")
    rows = seen[1]
    there = {int(r[0]) for r in rows["moves"]}
    for key, a, b, x in open_.values():
        if key in there:
            money["one", a] -= x
            money["two", b] += x
            moves.add(key)
    if there != moves or len(rows["moves"]) != len(moves):
        problems.append(f"moves: missing {sorted(moves - there)[:4]}, too many {sorted(there - moves)[:4]}, {len(rows['moves'])} rows of {len(moves)}")
    have = {(name, int(r[0])): int(r[1]) for name in ("one", "two") for r in rows[name]}
    wrong = {k: (have.get(k), money.get(k)) for k in have.keys() | money.keys() if have.get(k) != money.get(k)}
    if wrong or len(rows["one"]) + len(rows["two"]) != len(money):
        problems.append(f"money: {list(wrong.items())[:4]}")
    if sum(have.values()) != 2 * CLIENTS * KEYS * EACH:
        problems.append(f"the sum is {sum(have.values())}")
    again = {r[1] for r in rows["again"]} if rows["again"] and isinstance(rows["again"][0], tuple) else set()
    if len(again) > 1 or again and int(next(iter(again))) not in (turns, turns + 1):
        problems.append(f"the table that is made again has rows of {again}, the last was {turns}")
    if turn_open:
        turns += 1
    print(f"ROUND {round_} killed after {wait:.1f} s, {len(moves)} transfers, {len(open_)} open, {turns} times the same name, starts {took} s, {'FAILED ' + str(problems[:5]) if problems else 'all right'}", flush=True)
    if problems:
        raise SystemExit("FAILED")
    process, _ = start(WORK)
    Pg().run("DELETE FROM moves")
    all_moves += len(moves)
    moves.clear()
process.send_signal(signal.SIGTERM)
process.wait(300)
print(f"END {ROUNDS} rounds, {all_moves} transfers, {open_seen} were open at a kill, {turns} times the same name", flush=True)
if all_moves < ROUNDS * 50:
    raise SystemExit("FAILED too few transfers")
