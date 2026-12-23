# usage: ready_while_busy.py <red> <new folder> [rows=60000]     B-761
# One slow statement, first over HTTP, then over RedWire. What do the health addresses say, and do other requests still work?
import http.client, json, os, socket, struct, subprocess, sys, threading, time
RED, W = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]); ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 60000; P = 31100
os.makedirs(W); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def ask(path, sql=None, wait=900):
    c = http.client.HTTPConnection("127.0.0.1", P, timeout=wait); t = time.monotonic()
    try: c.request("POST" if sql else "GET", path, json.dumps({"query": sql}) if sql else None, {"content-type": "application/json"}); r = c.getresponse(); return r.status, r.read().decode(), time.monotonic() - t
    except OSError as e: return 0, repr(e), time.monotonic() - t
    finally: c.close()
def wire(sql):
    s = socket.create_connection(("127.0.0.1", P + 2), timeout=900); n = 0
    def send(kind, body): nonlocal n; n += 1; s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, n) + body)
    def some(k):
        b = b""
        while len(b) < k:
            x = s.recv(k - len(b))
            if not x: raise EOFError
            b += x
        return b
    def recv(): size, kind, *_ = struct.unpack("<IBBHQ", some(16)); return kind, some(size - 16)
    s.sendall(bytes([0xFE, 1])); send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "busy"}).encode()); recv(); send(0x13, b"{}"); recv()
    b = sql.encode(); send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0)); return recv()
p = subprocess.Popen([RED, "server", "--no-auth", "--path", f"{W}/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env=env, stdout=open(f"{W}/a.log", "ab"), stderr=subprocess.STDOUT)
try:
    while ask("/health/ready", wait=5)[0] != 200: time.sleep(.1)
    ask("/query", "CREATE TABLE t (id INT PRIMARY KEY, g INT, n INT)")
    for s in range(0, ROWS, 1000): ask("/query", "INSERT INTO t (id, g, n) VALUES " + ",".join(f"({i}, {i % 3}, {i % 97})" for i in range(s, s + 1000)))
    slow, size = "SELECT COUNT(*) FROM t a JOIN t b ON a.n + 0 = b.n + 0 WHERE a.id < {0} AND b.id < {0} AND a.g + b.n > 1000", 2000
    while True:   # find a size that needs 45 to 200 s
        t = ask("/query", slow.format(size)); print(f"size {size}: {t[0]} after {t[2]:.1f} s {t[1][:120]}", flush=True)
        while ask("/health/ready")[0] != 200: time.sleep(1); t = (t[0], t[1], 45)
        if t[2] >= 15 or size >= ROWS: break
        size = min(ROWS, int(size * 1.6))
    size = min(ROWS, int(size * 1.7))
    for name in ("HTTP", "RedWire"):
        answer = []; T = threading.Thread(target=lambda: answer.append(ask("/query", slow.format(size)) if name == "HTTP" else wire(slow.format(size)))); begun = time.monotonic(); T.start(); seen, others = {}, []; settled = 0
        while settled < 5 and time.monotonic() - begun < 900:
            for path in ("/health/live", "/health/ready", "/health/startup", "/health"):
                s, b, _ = ask(path, wait=5); k = (path, s, json.loads(b).get("reason") if b[:1] == "{" else b[:40]); e = seen.setdefault(k, [time.monotonic() - begun, 0]); e[1] = time.monotonic() - begun
                if path == "/health/ready": ok = s == 200
            r = ask("/query", "SELECT n FROM t WHERE id = 7"); others.append((r[0], r[2])); settled = settled + 1 if ok and not T.is_alive() else 0; time.sleep(1)
        print(f"== one slow statement over {name}: its answer {str(answer)[:260]}")
        for k, (a, b) in seen.items(): print(f"   {k}: from {a:.0f} s to {b:.0f} s")
        print(f"   {len(others)} other requests meanwhile: {sum(s == 200 for s, _ in others)} answered 200, slowest {max(t for _, t in others) * 1000:.0f} ms", flush=True)
finally: p.kill(); p.wait()
