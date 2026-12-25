"""One-row UPDATEs by 8 clients, the servers by turns. usage: cost.py TURNS SECONDS NAME=RED ..."""
import multiprocessing as mp, os, random, statistics, subprocess, sys, tempfile, time
import psycopg2

TURNS, SECONDS = int(sys.argv[1]), float(sys.argv[2])
ROWS, CLIENTS = 100_000, 8
TICK = os.sysconf("SC_CLK_TCK")

def connect(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()

def client(port, kind, w, end, out):
    cur, r, done = connect(port), random.Random(w), 0
    while time.monotonic() < end:
        i = r.randrange(ROWS // CLIENTS) * CLIENTS + w
        if kind == "rollback": cur.execute("BEGIN")
        cur.execute(f"UPDATE t SET n = n + 1 WHERE id = {i}")
        if kind == "rollback": cur.execute("ROLLBACK")
        done += 1
    out.put(done)

def cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / TICK

with tempfile.TemporaryDirectory() as folder:
    servers = {}
    for k, (name, red) in enumerate(a.split("=", 1) for a in sys.argv[3:]):
        port = 56400 + 10 * k; os.makedirs(f"{folder}/{name}")
        p = subprocess.Popen([os.path.abspath(red), "server", "--path", f"{folder}/{name}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{port}", "--http-bind", f"127.0.0.1:{port + 1}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(300):
            try: cur = connect(port); break
            except psycopg2.Error: time.sleep(0.1)
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)"); cur.execute("CREATE INDEX t_note ON t (note) USING HASH")
        for a in range(0, ROWS, 1000): cur.execute("INSERT INTO t (id, n, note) VALUES " + ", ".join(f"({i}, 0, 'note {i}')" for i in range(a, a + 1000)))
        servers[name] = (port, p)
    first = next(iter(servers))
    for kind in ("update", "rollback"):
        rate, cost = {n: [] for n in servers}, {n: [] for n in servers}
        for turn in range(-1, TURNS if kind == "update" else TURNS // 2):
            names = list(servers); names = names[turn % len(names):] + names[:turn % len(names)]
            for name in names:
                port, p = servers[name]; out = mp.Queue(); before = cpu(p.pid); end = time.monotonic() + SECONDS
                procs = [mp.Process(target=client, args=(port, kind, w, end, out)) for w in range(CLIENTS)]
                for c in procs: c.start()
                done = sum(out.get(timeout=60) for _ in procs)
                for c in procs: c.join()
                used = cpu(p.pid) - before
                if turn >= 0: rate[name].append(done / SECONDS); cost[name].append(used / done * 1e6)
        for name in servers:
            pairs = [b / a - 1 for a, b in zip(rate[first], rate[name])]; more = [b / a - 1 for a, b in zip(cost[first], cost[name])]
            print(f"COST {kind} {name}: {statistics.median(rate[name]):,.0f}/s, against {first} {100 * statistics.median(pairs):+.2f}%; server CPU {statistics.median(cost[name]):.1f} us per operation, {100 * statistics.median(more):+.2f}%", flush=True)
    for _, p in servers.values(): p.terminate()
print("RESULT done")
