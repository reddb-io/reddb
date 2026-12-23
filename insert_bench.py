# python3 insert_bench.py NEW_FOLDER NAME=RED NAME=RED ...
# Speed of single inserts with the default commit policy: one client, a single server and a primary. Linux only.
# Prints writes per second and the CPU time of the server for each write. "again" (the first program a second time) shows the noise.
import http.client, json, os, socket, statistics, struct, subprocess, sys, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); os.makedirs(OUT); PORT = int(os.environ.get("PORT", 56430))
N, ROUNDS = int(os.environ.get("N", 1500)), int(os.environ.get("ROUNDS", 6))
PROGRAMS = [x.split("=", 1) for x in sys.argv[2:]]; TICK = os.sysconf("SC_CLK_TCK")

def start(red, folder, extra):
    os.makedirs(folder); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--path", folder + "/data.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT+1}", "--wire-bind", f"127.0.0.1:{PORT+2}", *extra], env=env, stdin=subprocess.DEVNULL, stdout=open(folder + ".log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        try: urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health", timeout=5); return p
        except Exception:
            if p.poll() is not None: sys.exit("no start: " + open(folder + ".log").read()[-2000:])
            time.sleep(.1)
    sys.exit("no answer")
def cpu(p):
    f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / TICK
class Http:
    def __init__(s): s.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60); s.c.connect(); s.c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    def post(s, path, body):
        s.c.request("POST", path, json.dumps(body), {"content-type": "application/json"}); r = s.c.getresponse(); b = r.read()
        if not 200 <= r.status < 300: sys.exit(f"{path} {body}: {r.status} {b[:300]}")
        return b
    def sql(s, q): return s.post("/query", {"query": q})
class Wire:
    def __init__(s):
        s.s = socket.create_connection(("127.0.0.1", PORT + 2), 60); s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.n = 2
        s.s.sendall(bytes([0xFE, 1]))
        s.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous", "bearer"], "features": 0, "client_name": "bench"}).encode()); assert s.read()[0] == 0x11
        s.send(0x13, b""); assert s.read()[0] == 0x14
    def send(s, kind, body): s.n += 1; s.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, s.n) + body)
    def exactly(s, n):
        out = b""
        while len(out) < n:
            part = s.s.recv(n - len(out)); assert part, "closed"; out += part
        return out
    def read(s):
        length, kind = struct.unpack("<IB", s.exactly(16)[:5]); return kind, s.exactly(length - 16)
    def ask(s, kind, body, want):
        s.send(kind, body); k, b = s.read()
        if k != want: sys.exit(f"RedWire {kind}: {k} {b[:300]}")
def name(s): b = s.encode(); return struct.pack("<H", len(b)) + b
def row(i):
    v = f"note {i} of a small row".encode()
    return name("t") + struct.pack("<H", 2) + name("id") + name("note") + struct.pack("<I", 1) + b"\x01" + struct.pack("<q", i) + b"\x03" + struct.pack("<I", len(v)) + v
def ways(h, w):
    note = lambda i: f"note {i} of a small row"
    return {
        "HTTP, SQL INSERT": lambda i: h.sql(f"INSERT INTO t (id, note) VALUES ({i}, '{note(i)}')"),
        "HTTP, POST /collections/t/rows": lambda i: h.post("/collections/t/rows", {"fields": {"id": i, "note": note(i)}}),
        "HTTP, SQL UPDATE of one row": lambda i: h.sql(f"UPDATE t SET note = 'x{i}' WHERE id = {i}"),
        "RedWire, SQL INSERT": lambda i: w.ask(0x01, f"INSERT INTO t (id, note) VALUES ({i}, '{note(i)}')".encode(), 0x02),
        "RedWire, binary insert of one row": lambda i: w.ask(0x06, row(i), 0x05),
        "HTTP, QUEUE PUSH": lambda i: h.sql(f"QUEUE PUSH q 'message {i}'"),
        "HTTP, QUEUE POP": lambda i: h.sql("QUEUE POP q"),
    }
got = {}
for turn in range(ROUNDS):
    for mode, extra in (("single server", []), ("primary", ["--role", "primary"])):
        order = PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]
        for title, red in order:
            p = start(red, f"{OUT}/{turn}-{mode.split()[0]}-{title}", extra)
            try:
                h, w = Http(), Wire(); h.sql("CREATE TABLE t (id INT PRIMARY KEY, note TEXT)"); h.sql("CREATE QUEUE q")
                for n, (way, call) in enumerate(ways(h, w).items()):
                    first = {"HTTP, SQL UPDATE of one row": 0}.get(way, n * N)
                    c, t = cpu(p), time.monotonic()
                    for i in range(first, first + N): call(i)
                    s = time.monotonic() - t; got.setdefault((mode, way), {}).setdefault(title, []).append((N / s, (cpu(p) - c) / N * 1e6))
            finally: p.kill(); p.wait()
        print(f"round {turn + 1} {mode}", flush=True)
names = [n for n, _ in PROGRAMS]; base = names[0]
print(f"\nMedian of {ROUNDS} rounds, {N} writes each. Difference to {base}.\n\n| server | write | " + " | ".join(f"{n}: writes/s | {n}: CPU µs" for n in names) + " |\n|---|---|" + "---|" * (2 * len(names)))
for (mode, way), by in got.items():
    m = {n: [statistics.median(x[k] for x in by[n]) for k in (0, 1)] for n in names}
    print(f"| {mode} | {way} | " + " | ".join(f"{m[n][0]:,.0f} ({(m[n][0] / m[base][0] - 1) * 100:+.1f}%) | {m[n][1]:.0f} ({(m[n][1] / m[base][1] - 1) * 100:+.1f}%)" for n in names) + " |")
