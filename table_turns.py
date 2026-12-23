# python3 table_turns.py NEW_FOLDER main=RED new=RED
# one table with 100,000 rows, ORDER BY without LIMIT, both servers open, 10 calls each by turns
import json, os, statistics, subprocess, sys, time, urllib.request
OUT = os.path.abspath(sys.argv[1]); os.makedirs(OUT); S = {}
def query(port, sql):
    r = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": sql}).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(r, timeout=300) as x: return x.read()
for k, (name, red) in enumerate(x.split("=", 1) for x in sys.argv[2:]):
    port = 47100 + 10 * k; env = {a: b for a, b in os.environ.items() if not a.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--path", f"{OUT}/{name}.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port+1}", "--wire-bind", f"127.0.0.1:{port+2}"], env=env, stdin=subprocess.DEVNULL, stdout=open(f"{OUT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        try: urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5); break
        except Exception:
            if p.poll() is not None: sys.exit(open(f"{OUT}/{name}.log").read()[-2000:])
            time.sleep(.2)
    query(port, "CREATE TABLE l (id INT, grp INT, m INT, z INT, a TEXT, b TEXT)")
    for a in range(0, 100000, 500):
        query(port, "INSERT INTO l (id, grp, m, z, a, b) VALUES " + ", ".join(f"({i}, 1, {i * 7919 % 100003}, {'NULL' if i % 9 == 0 else i * 31 % 50}, 'a{i * 104729 % 100000:039d}', 'b{i:039d}')" for i in range(a, a + 500)))
    S[name] = (port, p, [])
for call in range(12):
    for name in (list(S) if call % 2 else list(S)[::-1]):
        port, p, times = S[name]; t = time.monotonic(); query(port, f"SELECT id, m FROM l ORDER BY m -- {call}")
        if call > 1: times.append(time.monotonic() - t)
for name, (port, p, times) in S.items():
    print(name, "min %.3f median %.3f max %.3f" % (min(times), statistics.median(times), max(times)), [round(x, 2) for x in times]); p.terminate(); p.wait(100)
