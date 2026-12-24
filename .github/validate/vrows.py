# vrows.py RED...   How many rows does one INSERT take, and what does the largest text (1 MiB) cost? RedWire, loopback, throwaway data.
import json, os, re, shutil, struct, subprocess, sys, tempfile, threading, time
REDS = [a.split("=") for a in sys.argv[1:]]; sys.argv = ["vload.py", "0", "0", "0", "x"]; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import vload
def start(red):
    d = tempfile.mkdtemp(prefix="vrows."); p = subprocess.Popen([red, "server", "--role", "standalone", "--no-auth", "--http", "--path", d + "/a.rdb", "--http-bind", "127.0.0.1:15900", "--wire-bind", "127.0.0.1:15950"], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT); vload.WIRE = 15950
    for _ in range(200):
        try: w = vload.Wire(); break
        except OSError: time.sleep(.05)
    w.s.settimeout(300); return p, w, d
def peak(p): return int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{p.pid}/status").read())[1]) // 1024
def now(p): return int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{p.pid}/status").read())[1]) // 1024
def params(w, sql, values):
    b = sql.encode(); body = b"".join(bytes([2]) + struct.pack("<q", v) if isinstance(v, int) else bytes([4]) + struct.pack("<I", len(v)) + v.encode() for v in values)
    w.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", len(values)) + body); k, got = w.recv()
    if k != 2 or b'"ok":false' in got[:200]: raise RuntimeError(got[:300])
def text(cols, rows, item): return "INSERT INTO t (" + ", ".join(f"c{k}" for k in range(cols)) + ") VALUES " + ",".join("(" + ",".join(item(r, k) for k in range(cols)) + ")" for r in range(rows))
for name, red in REDS:
    print(f"== {name}")
    for cols in (2, 10, 50):
        for way in ("parameters", "expressions"):
            p, w, d = start(red); w.ask("CREATE TABLE t (" + ", ".join(f"c{k} INTEGER" for k in range(cols)) + ")"); lo, hi, last = 0, 1, ""
            def go(rows):
                try:
                    if way == "parameters": params(w, text(cols, rows, lambda r, k: f"${r * cols + k + 1}"), [1] * (rows * cols))
                    else: w.ask(text(cols, rows, lambda r, k: f"CAST({k} AS INTEGER)"))
                    return None
                except (RuntimeError, OSError, EOFError) as e: return str(e)[:230]
            while (e := go(hi)) is None and hi < 1 << 20: lo, hi = hi, hi * 2
            last = e
            while hi - lo > 1:
                if p.poll() is not None: print("SERVER GONE"); break
                mid = (lo + hi) // 2
                try: w.ask("SELECT 1")
                except Exception: w = vload.Wire(); w.s.settimeout(300)
                e = go(mid)
                if e is None: lo = mid
                else: hi, last = mid, e
            print(f"{cols} columns, {way}: {lo} rows pass, more: {last}", flush=True); p.kill(); p.wait(); shutil.rmtree(d)
    # The worst text of 1 MiB: many tiny rows, many tiny list items, one row after another refused at its end.
    fill = lambda head, item, tail="": head + ",".join([item] * ((1048576 - len(head) - len(tail)) // (len(item) + 1))) + tail
    query = "SELECT COUNT(*) AS n FROM t WHERE c0 IN ("
    cases = [("rows (1)", fill("INSERT INTO t (c0) VALUES ", "(1)")), ("rows with CAST", fill("INSERT INTO t (c0) VALUES ", "(CAST(1 AS INTEGER))")), ("list of 1", fill(query, "1", ")")), ("list of 1+1", fill(query, "1+1", ")")), ("rows, then an error", fill("INSERT INTO t (c0) VALUES ", "(1)", ",(1")), ("rows of [1,1]", fill("INSERT INTO v VECTOR (dense) VALUES ", "([1,1])"))]
    if name == "rows":
        cases.extend([("accepted IN literal boundary", query + "1," * 16384 + "1)"), ("accepted IN expression boundary", query + "1+1," * 8192 + "1)"), ("accepted VALUES boundary", "INSERT INTO t (c0) VALUES (CAST(1 AS INTEGER))" + ",(1)" * 65535)])
    for what, sql in cases:
        for clients in (1, 32):
            gate = threading.Barrier(clients, timeout=30)
            p, w, d = start(red); w.ask("CREATE TABLE t (c0 INTEGER)"); w.ask("CREATE VECTOR v DIM 2 METRIC cosine"); before = now(p); took = []; errors = set()
            def run():
                try: c = vload.Wire(); c.s.settimeout(300); gate.wait()
                except (OSError, threading.BrokenBarrierError) as e: errors.add(repr(e)); return
                t = time.time()
                try: c.ask(sql)
                except Exception as e: errors.add(str(e)[:160])
                took.append(time.time() - t)
            ts = [threading.Thread(target=run) for _ in range(clients)]; [t.start() for t in ts]; [t.join() for t in ts]
            alive = p.poll() is None; print(f"{what}, {clients} clients: slowest {max(took):.2f} s, memory {before} -> peak {peak(p) if alive else '?'} MB, server {'runs' if alive else 'GONE'} {sorted(errors)[:2] or ''}", flush=True); p.kill(); p.wait(); shutil.rmtree(d)
            assert alive and len(took) == clients, (what, clients, errors)
            if what.startswith("accepted"): assert not errors, (what, errors)
            if name == "rows" and what.startswith("list of "): assert errors and all("max_extra_in_tokens" in e for e in errors), (what, errors)
