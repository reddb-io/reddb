# replica.py PROGRAM DIR good|bad: B-651, 300 vector collections. (1) MODE APPROXIMATE on every one of them, before and after a stop and a kill.
# (2) one replica that follows from the start and one that joins when all 300 exist: both start again and find the vectors. Loopback, made-up data, no login.
import json, os, signal, subprocess, sys, time, urllib.error, urllib.request
RED, W, WANT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3]; P, R1, R2 = 15960, 15970, 15980; N = 300; bad = 0
os.makedirs(W); ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def http(port, path, body=None, timeout=120):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except Exception as e: return 0, repr(e)
def sql(port, q): return http(port, "/query", {"query": q})
def rows(port, q):
    s, t = sql(port, q)
    return [r["values"] for r in json.loads(t)["result"]["records"]] if s == 200 else f"{s} {t[:160]}"
def check(what, good, more=""):
    global bad; bad += not good; print("PASS" if good else "FAIL", what, more, flush=True)
def start(name, port, *extra):
    d = os.path.join(W, name); os.makedirs(d, exist_ok=True); log = open(os.path.join(W, name + ".log"), "ab")
    p = subprocess.Popen([RED, "server", "--path", os.path.join(d, "data.rdb"), "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}", *extra], env=ENV, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    for _ in range(480):
        if p.poll() is not None: break
        if http(port, "/health", timeout=5)[0]: return p
        time.sleep(.25)
    p.kill(); print("   does not start:", name, open(log.name, errors="replace").read()[-600:]); return None
def end(p, kill): p.kill() if kill else p.send_signal(signal.SIGTERM); return p.wait(120)
def wrong(port, mode, first=0, last=N):
    """[1,0] must find 'east', [0,1] must find 'north', in every collection."""
    out = []
    for n in range(first, last):
        for v, want in (("[1,0]", f"east {n}"), ("[0,1]", f"north {n}")):
            r = rows(port, f"VECTOR SEARCH small_{n} SIMILAR TO {v} {mode} LIMIT 1")
            if not (isinstance(r, list) and r and r[0].get("content") == want): out.append((n, r)); break
    return out
def searches(where, port, modes=("", "MODE APPROXIMATE")):
    for m in modes: w = wrong(port, m); check(f"{where}: {m or 'default search'}", not w, f"{N} collections, wrong {len(w)} {w[:2]}")
def follows(where, port):
    t = time.monotonic(); w = [1]
    while w and time.monotonic() - t < 90:
        w = wrong(port, "MODE EXACT")
        if w: time.sleep(1)
    check(f"{where}: has all vectors", not w, f"{time.monotonic()-t:.0f} s, wrong {len(w)} {w[:2]}")
def health(where, port): s, t = http(port, "/health"); check(f"{where}: health", s == 200, "" if s == 200 else f"{s} {t[t.find(chr(34)+'issues'):][:200]}")
REP = ("--role", "replica", "--primary-addr", f"http://127.0.0.1:{P+1}")
a = start("primary", P, "--role", "primary"); b = start("early", R1, *REP); check("primary and first replica start", bool(a and b))
refused = []
for n in range(N):
    for q in (f"CREATE VECTOR small_{n} DIM 2 METRIC cosine", f"INSERT INTO small_{n} VECTOR (dense, content) VALUES ([1.0, 0.0], 'east {n}'), ([0.0, 1.0], 'north {n}'), ([0.7, 0.7], 'between {n}')"):
        s, t = sql(P, q)
        if s != 200: refused.append((n, s, t[:120]))
    if n % 20 == 19:
        s, t = http(P, "/checkpoint", {})
        if s != 200: refused.append((n, "checkpoint", s, t[:120]))
check("300 collections with 3 vectors", not refused, f"refused {len(refused)} {refused[:1]}"); health("primary", P); searches("primary", P)
follows("replica from the start", R1); health("replica from the start", R1); searches("replica from the start", R1, ("",))
c = start("late", R2, *REP); check("replica that joins late starts", bool(c))
if c: follows("replica that joins late", R2); health("replica that joins late", R2); searches("replica that joins late", R2)
for kill in (False, True):
    how = "kill" if kill else "stop"
    for name, port, p, extra in (("primary", P, a, ("--role", "primary")), ("early", R1, b, REP), ("late", R2, c, REP)):
        if not p: continue
        end(p, kill); p = start(name, port, *extra); check(f"{name} starts after a {how}", bool(p))
        if name == "primary": a = p
        elif name == "early": b = p
        else: c = p
        if not p: continue
        if name != "primary": follows(f"{name} after a {how}", port)
        health(f"{name} after a {how}", port); searches(f"{name} after a {how}", port)
    if a and b: # a change after the restart still arrives
        n = 7 if kill else 280; s, t = sql(P, f"INSERT INTO small_{n} VECTOR (dense, content) VALUES ([-1.0, 0.0], 'west {how}')"); check(f"insert after a {how}", s == 200, t[:160] if s != 200 else "")
        for name, port, p in (("early", R1, b), ("late", R2, c)):
            if not p: continue
            t0 = time.monotonic(); r = None
            while time.monotonic() - t0 < 60:
                r = rows(port, f"VECTOR SEARCH small_{n} SIMILAR TO [-1,0] MODE EXACT LIMIT 1")
                if isinstance(r, list) and r and r[0].get("content") == f"west {how}": break
                time.sleep(.5)
            check(f"{name}: new vector after a {how}", isinstance(r, list) and bool(r) and r[0].get("content") == f"west {how}", str(r)[:160])
        for m in ("", "MODE APPROXIMATE"): r = rows(P, f"VECTOR SEARCH small_{n} SIMILAR TO [-1,0] {m} LIMIT 1"); check(f"primary: new vector after a {how}, {m or 'default'}", isinstance(r, list) and bool(r) and r[0].get("content") == f"west {how}", str(r)[:160])
for p in (a, b, c):
    if p: end(p, True)
print("\nFAIL", bad); sys.exit(bool(bad) and WANT == "good")
