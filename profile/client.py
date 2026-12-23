"""Load for a profile of key/value batches, over RedWire.   usage: client.py <port> <batches> <kind> [server pid]
kinds: txn = BEGIN; INSERT 100 pairs; COMMIT    plain = INSERT 100 pairs    table = the same rows into a table (txn)    put = 100 single KV PUT    one = SELECT 1, 3 times
Prints the time from sending to the answer, and with a pid the processor time of each server thread. Loopback only, own test data."""
import glob, json, os, socket, statistics, sys, time
from struct import pack, unpack
port, batches, kind = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]; pid = sys.argv[4] if len(sys.argv) > 4 else None
s = socket.create_connection(("127.0.0.1", port), 60); s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); n = 0
def exact(k):
    b = b""
    while len(b) < k:
        x = s.recv(k - len(b)); assert x, "closed"; b += x
    return b
def send(k, body):
    global n; n += 1; s.sendall(pack("<IBBHQ", 16 + len(body), k, 0, 0, n) + body)
    size, kind_, _, _, _ = unpack("<IBBHQ", exact(16)); return kind_, exact(size - 16)
s.sendall(bytes([0xFE, 1])); assert send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "profile"}).encode())[0] == 0x11; assert send(0x13, b"{}")[0] == 0x14
def frame(sql): b = sql.encode(); return pack("<I", len(b)) + b + pack("<I", 0)
spent = [0.0]; parts = {}
def run(body, name):
    t = time.perf_counter(); k, r = send(0x28, body); t = time.perf_counter() - t; spent[0] += t; parts.setdefault(name, []).append(t); assert k == 2 and b'"error"' not in r[:200], r[:300]
def tasks():
    out = {}
    for d in glob.glob(f"/proc/{pid}/task/*"):
        try: a, b, _ = map(int, open(d + "/schedstat").read().split()); out[d.rsplit("/", 1)[1]] = (open(d + "/comm").read().strip(), a, b, sum(int(l.split()[1]) for l in open(d + "/status") if "ctxt_switches" in l))
        except OSError: pass
    return out
for sql in ("CREATE KV IF NOT EXISTS pairs", "CREATE TABLE IF NOT EXISTS rows_ (name TEXT, note TEXT)"): run(frame(sql), "setup")
tag = f"{kind}{int(time.time() * 10) % 10**7}"; value = lambda i: (f"{i * 2654435761 % 2**32:08x}" * 32)
def body(b):
    v = ",".join(f"('{tag}_{b * 100 + i:07d}','{value(b * 100 + i)}')" for i in range(100))
    return frame(f"INSERT INTO rows_ (name, note) VALUES {v}" if kind == "table" else f"INSERT INTO pairs KV (key, value) VALUES {v}")
begin, commit = frame("BEGIN"), frame("COMMIT"); work = [body(b) for b in range(batches)] if kind in ("txn", "plain", "table") else None
puts = [frame(f"KV PUT pairs.{tag}_{i:07d} = '{value(i)}'") for i in range(batches * 100)] if kind == "put" else None; one = frame("SELECT 1")
parts.clear(); spent[0] = 0; before = tasks() if pid else {}; t0 = time.perf_counter()
for b in range(batches):
    if kind in ("txn", "table"): run(begin, "BEGIN"); run(work[b], "INSERT"); run(commit, "COMMIT")
    elif kind == "plain": run(work[b], "INSERT")
    elif kind == "put": [run(x, "PUT") for x in puts[b * 100:b * 100 + 100]]
    else: [run(one, "SELECT 1") for _ in range(3)]
wall = time.perf_counter() - t0; after = tasks() if pid else {}; keys = batches * 100
print(f"{kind}: {keys / wall:,.0f} keys/s, {wall / keys * 1e6:.2f} us per key, of it sending to answer {spent[0] / keys * 1e6:.2f} us;  " + ", ".join(f"{k} median {statistics.median(v) * 1e6:.0f} us x {len(v) / batches:.0f}" for k, v in parts.items()))
rows = sorted(((a - before.get(t, (0, 0, 0, 0))[1], w - before.get(t, (0, 0, 0, 0))[2], c - before.get(t, (0, 0, 0, 0))[3], name, t) for t, (name, a, w, c) in after.items()), reverse=True)
for cpu, wait, sw, name, t in rows[:12]:
    if cpu > 1e5: print(f"   thread {name:18} {t:>8}: on the processor {cpu / 1000 / keys:7.3f} us per key, ready but waiting for a processor {wait / 1000 / keys:6.3f}, {sw / batches:6.2f} switches per batch")
