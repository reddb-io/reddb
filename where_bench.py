# usage: where_bench.py <new folder> main=RED new=RED [again=RED]     B-764
# A WHERE with a calculation on 100,000 rows, by turns, with 1 and 8 clients. Milliseconds per statement (median of the turns).
import http.client, json, os, statistics, subprocess, sys, threading, time
W = os.path.abspath(sys.argv[1]); REDS = [a.split("=", 1) for a in sys.argv[2:]]; ROWS, TURNS = 100_000, 7; os.makedirs(W)
Q = {"BIGINT column + 1": "SELECT COUNT(*) FROM t WHERE big + 1 = {0}", "BIGINT column * 2 - other": "SELECT COUNT(*) FROM t WHERE big * 2 - other > {0}", "INT column % 7": "SELECT COUNT(*) FROM t WHERE small % 7 = {1}",
     "documents": "SELECT COUNT(*) FROM d WHERE big + 1 = {0}", "no calculation": "SELECT COUNT(*) FROM t WHERE big = {0}", "FLOAT column + 1": "SELECT COUNT(*) FROM t WHERE f + 1 = {0}"}
def ask(port, sql, c=None):
    c = c or http.client.HTTPConnection("127.0.0.1", port, timeout=300); c.request("POST", "/query", json.dumps({"query": sql}), {"content-type": "application/json"}); r = c.getresponse(); b = r.read().decode()
    if r.status != 200: raise RuntimeError(f"{sql[:100]}: {r.status} {b[:300]}")
    return b
servers = []
try:
    for k, (name, red) in enumerate(REDS):
        p = 32000 + 10 * k; env = {a: b for a, b in os.environ.items() if not a.startswith(("RED_", "REDDB_"))}
        servers.append(subprocess.Popen([os.path.abspath(red), "server", "--no-auth", "--path", f"{W}/{name}.rdb", "--http-bind", f"127.0.0.1:{p}", "--grpc-bind", f"127.0.0.1:{p+1}", "--wire-bind", f"127.0.0.1:{p+2}"], env=env, cwd=W, stdout=open(f"{W}/{name}.log", "ab"), stderr=subprocess.STDOUT))
        for _ in range(600):
            try:
                c = http.client.HTTPConnection("127.0.0.1", p, timeout=5); c.request("GET", "/health/ready")
                if c.getresponse().status == 200: break
            except OSError: pass
            time.sleep(.1)
        ask(p, "CREATE TABLE t (id INT, big BIGINT, other BIGINT, small INT, f FLOAT)"); ask(p, "CREATE DOCUMENT d")
        for s in range(0, ROWS, 500):
            ask(p, "INSERT INTO t (id, big, other, small, f) VALUES " + ",".join(f"({i}, {i * 90000000001}, {i}, {i}, {i}.5)" for i in range(s, s + 500)))
            ask(p, "INSERT INTO d DOCUMENT VALUES " + ",".join(f'({{"id": {i}, "big": {i * 90000000001}}})' for i in range(s, s + 500)))
    for name, port in [(name, 32000 + 10 * k) for k, (name, _) in enumerate(REDS)]:
        try: print(name, "small % 7 = 12 % 7:", ask(port, "SELECT COUNT(*) AS n FROM t WHERE small % 7 = 12 % 7")[-150:])
        except RuntimeError as e: print(name, e)
    n = [0]
    def turn(k, q, clients):
        times = []
        def go(j):
            c = http.client.HTTPConnection("127.0.0.1", 32000 + 10 * k, timeout=300)
            for _ in range(3): n[0] += 1; t = time.perf_counter(); ask(0, q.format(n[0] * 8 + j, (n[0] * 8 + j) % 7), c); times.append((time.perf_counter() - t) * 1000)
        T = [threading.Thread(target=go, args=(j,)) for j in range(clients)]; [t.start() for t in T]; [t.join() for t in T]; return statistics.median(times)
    for clients in (1, 8):
        for label, q in Q.items():
            got = {name: [] for name, _ in REDS}
            for t in range(TURNS):
                order = list(enumerate(REDS)); order = order if t % 2 else order[::-1]
                for k, (name, _) in order: got[name].append(turn(k, q, clients))
            print(f"{clients} clients | {label} | " + " | ".join(f"{name} {statistics.median(v):.1f} ms ({min(v):.1f} to {max(v):.1f})" for name, v in got.items()), flush=True)
finally:
    for s in servers: s.kill(); s.wait()
