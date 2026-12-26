"""B-1217: closed.py main=PROGRAM new=PROGRAM   Made-up data, light.

1. How long does the server work for a read whose client has closed the connection, over PostgreSQL and RedWire?
2. What do short statements cost? Six pairs, both servers at the same time, the same statements in turns of 200."""
import collections, json, os, random, shutil, socket, statistics, struct, subprocess, sys, tempfile, time
from bench_common import cursor, wait
import psycopg2

ROWS, PAIRS, TURNS, EACH = 100_000, 6, 30, 200
LONG = "SELECT COUNT(*) FROM t a JOIN t b ON a.v < b.v WHERE a.id + b.id < 0"
def say(text): print(text, flush=True)


class RedWire:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port)); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.at = 0
        self.s.sendall(b"\xfe\x01"); self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 0}).encode()); assert self.read()[0] == 0x11
        self.send(0x13, b"{}"); kind, body = self.read(); assert kind == 0x14, body
    def send(self, kind, body):
        self.at += 1; self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.at) + body)
    def exactly(self, n):
        parts = b""
        while len(parts) < n:
            part = self.s.recv(n - len(parts))
            if not part: raise SystemExit("FAILED: RedWire closed")
            parts += part
        return parts
    def read(self):
        length, kind, *_ = struct.unpack("<IBBHQ", self.exactly(16)); return kind, self.exactly(length - 16)
    def ask(self, sql, kind=0x01):
        self.send(kind, sql.encode()); kind, body = self.read()
        if kind == 0x03: raise SystemExit(f"FAILED {sql[:200]}: {body[:300]}")
        return body


def start(program, port):
    folder = tempfile.mkdtemp(); out = open(f"{folder}/log", "wb")
    p = subprocess.Popen([os.path.abspath(program), "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{port}", "--http-bind", f"127.0.0.1:{port + 1}", "--wire-bind", f"127.0.0.1:{port + 2}"], stdout=out, stderr=out)
    wait(port, p); cur = cursor(port); cur.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, note TEXT)"); cur.execute("CREATE TABLE w (id BIGINT PRIMARY KEY, v BIGINT)")
    for at in range(0, ROWS, 1000): cur.execute("INSERT INTO t (id, v, note) VALUES " + ",".join(f"({i}, {i * 7919 % ROWS}, 'note {i}')" for i in range(at, at + 1000)))
    return folder, p, cur, RedWire(port + 2)


def cpu(p): fields = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def busy_after_close(p, limit=20):
    """Seconds until the server has had a quiet second, at most `limit`."""
    begin = time.monotonic(); quiet = 0
    while time.monotonic() - begin < limit:
        before = cpu(p); time.sleep(0.25); quiet = quiet + 1 if cpu(p) - before < 0.05 else 0
        if quiet == 4: return time.monotonic() - begin - 1
    return None


def abandon(name, program, port):
    folder, p, cur, wire = start(program, port); time.sleep(2)
    def pg():
        c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb"); fd = c.fileno(); body = LONG.encode() + b"\0"
        # Two queries at once, as a driver sends them that doesn't wait.
        os.write(fd, (b"Q" + struct.pack(">I", len(body) + 4) + body) * 2); return c.close
    def redwire(kind):
        def run(): c = RedWire(port + 2); c.send(kind, LONG.encode()); return c.s.close
        return run
    for way, run in (("PostgreSQL", pg), ("RedWire, text", redwire(0x01)), ("RedWire, binary", redwire(0x07))):
        close = run(); before = cpu(p); time.sleep(3); used = cpu(p) - before; close(); after = busy_after_close(p)
        say(f"CLOSED {name:5} {way:16} worked {used:4.1f} s of CPU in 3 s before the end, and {'more than 20 s' if after is None else f'{after:.1f} s'} after it")
        if used < 1: raise SystemExit("FAILED: the long read is not long")
        if name == "new" and (after is None or after > 3): raise SystemExit("FAILED: the read goes on")
        if after is None: p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True); folder, p, cur, wire = start(program, port); time.sleep(2)
    p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)


programs = [argument.split("=", 1) for argument in sys.argv[1:]]
for name, program in programs: abandon(name, program, 57400)

def cases(cur, wire, fresh):
    return {
        "PostgreSQL, read by key": lambda i: cur.execute(f"SELECT v FROM t WHERE id = {i}"),
        "PostgreSQL, small INSERT": lambda i: cur.execute(f"INSERT INTO w (id, v) VALUES ({next(fresh)}, 1)"),
        "PostgreSQL, UPDATE by key": lambda i: cur.execute(f"UPDATE t SET note = 'x' WHERE id = {i}"),
        "RedWire, read by key": lambda i: wire.ask(f"SELECT v FROM t WHERE id = {i}"),
        "RedWire binary, read by key": lambda i: wire.ask(f"SELECT v FROM t WHERE id = {i}", 0x07),
        "RedWire binary, 100 rows": lambda i: wire.ask(f"SELECT id, v FROM t WHERE id >= {i} AND id < {i + 100}", 0x07),
        "RedWire, small INSERT": lambda i: wire.ask(f"INSERT INTO w (id, v) VALUES ({next(fresh)}, 1)"),
        "RedWire, UPDATE by key": lambda i: wire.ask(f"UPDATE t SET note = 'x' WHERE id = {i}"),
    }

every = collections.defaultdict(list); level = collections.defaultdict(list)
for pair in range(PAIRS):
    order = programs if pair % 2 == 0 else programs[::-1]
    servers = {name: start(program, 57500 + 10 * at) for at, (name, program) in enumerate(order)}; time.sleep(3)
    asks = {name: cases(cur, wire, iter(range(10**9))) for name, (_, _, cur, wire) in servers.items()}
    for case in asks["main"]:
        source = random.Random(pair); times = {name: [] for name in servers}
        for turn in range(TURNS + 2):
            keys = [source.randrange(ROWS - 100) for _ in range(EACH)]
            for name in (servers if turn % 2 == 0 else list(servers)[::-1]):
                ask = asks[name][case]; begin = time.perf_counter()
                for i in keys: ask(i)
                if turn >= 2: times[name].append((time.perf_counter() - begin) / EACH * 1e6)
        old, new = (statistics.median(times[name]) for name in ("main", "new")); every[case].append(new / old - 1); level[case].append((old, new))
    for folder, p, _, _ in servers.values(): p.kill(); p.wait(); shutil.rmtree(folder, ignore_errors=True)
    say(f"  pair {pair + 1} done, {order[0][0]} first")
say("microseconds for one statement: median of six pairs")
for case, changes in every.items():
    old, new = (statistics.median(pair[at] for pair in level[case]) for at in (0, 1))
    say(f"RESULT {case:30} main {old:6.1f}   new {new:6.1f}   {statistics.median(changes) * 100:+5.1f}%   from {min(changes) * 100:+5.1f}% to {max(changes) * 100:+5.1f}%")
say("END")
