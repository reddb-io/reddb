"""Writers of different rows of one table, RedDB programs and PostgreSQL 18 by turns, with pgbench.
usage: heavy.py ROUNDS SECONDS ROWS PG_BIN NAME=RED ...

After every run the sum of the counters must have grown by exactly what the finished
transactions added, or the row is reported as WRONG."""
import os, re, statistics, subprocess, sys, tempfile, time
import psycopg2

ROUNDS, SECONDS, ROWS, PG = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
CLIENTS = (1, 8, 48)
KEY = f"\\set a random(0, {ROWS // 48 - 1}) * 48 + :client_id\n\\set b random(0, {ROWS // 48 - 1}) * 48 + :client_id\n\\set c :b + 10\n"
UPDATE = "UPDATE t SET amount = amount + 1 WHERE id = :{};\n"
# name: script, what one transaction adds to the sum
LOADS = {
    "UPDATE alone": (KEY + UPDATE.format("a"), 1),
    "SELECT and UPDATE alone": (KEY + "SELECT amount FROM t WHERE code = :b;\n" + UPDATE.format("a"), 1),
    "BEGIN, 2 UPDATEs, COMMIT": (KEY + "BEGIN;\n" + UPDATE.format("a") + UPDATE.format("b") + "COMMIT;\n", 2),
    "BEGIN, SELECT, UPDATE, SELECT range, COMMIT": (KEY + "BEGIN;\nSELECT amount FROM t WHERE id = :a;\n" + UPDATE.format("a") + "SELECT id, amount FROM t WHERE code >= :b AND code < :c;\nCOMMIT;\n", 1),
}
TICK = os.sysconf("SC_CLK_TCK")

def cursor(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()

def one(port, sql):
    cur = cursor(port); cur.execute(sql); value = cur.fetchone()[0]; cur.connection.close(); return int(value)

def processes(pid):
    """The server and its children: PostgreSQL has one for each client."""
    children = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
    return [pid] + [int(c) for c in children]

def cpu(pid):
    total = 0
    for p in processes(pid):
        try: f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()
        except FileNotFoundError: continue
        # Ended children are in the numbers of the parent.
        total += sum(int(x) for x in (f[11:15] if p == pid else f[11:13]))
    return total / TICK

def wait(port):
    for _ in range(600):
        try: cursor(port).connection.close(); return
        except psycopg2.Error: time.sleep(0.1)
    raise SystemExit(f"no server on {port}")

def fill(port, real):
    cur = cursor(port)
    cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    cur.execute("CREATE INDEX t_code ON t (code)" + ("" if real else " USING BTREE"))
    for a in range(0, ROWS, 1000):
        cur.execute("INSERT INTO t (id, code, amount, note) VALUES " + ", ".join(f"({i}, {i}, 1, 'note {i}')" for i in range(a, min(a + 1000, ROWS))))
    if real: cur.execute("VACUUM ANALYZE t")
    try: cur.execute("CHECKPOINT")
    except psycopg2.Error as e: print(f"CHECKPOINT: {str(e).splitlines()[0]}")
    cur.connection.close()

def pgbench(folder, name, port, clients, seconds, log=()):
    return subprocess.run([f"{PG}/pgbench", "-n", "-M", "simple", "-h", "127.0.0.1", "-p", str(port), "-U", "reddb", "-c", str(clients), "-j", str(min(clients, 2)), "-T", str(seconds), *log, "-f", f"{folder}/script.sql", "reddb"], capture_output=True, text=True, timeout=seconds + 600)

EVENTS = ("io_uring:io_uring_submit_req", "syscalls:sys_enter_fdatasync", "syscalls:sys_enter_fsync")

def flushes(folder, name, port, pid, clients):
    """Flushes of the log for each finished transaction."""
    if name == "postgresql":
        sql = "SELECT COALESCE(SUM(fsyncs), 0)::BIGINT FROM pg_stat_io WHERE object = 'wal'"
        before = one(port, sql); run = pgbench(folder, name, port, clients, 5); time.sleep(1.5)
        count = one(port, sql) - before
    else:
        t = subprocess.Popen(["sudo", "perf", "stat", "-x", ",", "-e", ",".join(EVENTS), "-p", str(pid)], stderr=subprocess.PIPE, text=True)
        time.sleep(1); run = pgbench(folder, name, port, clients, 5)
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"])
        lines = [l.split(",") for l in t.communicate(timeout=60)[1].splitlines()]
        counts = [int(l[0]) for l in lines if len(l) > 2 and l[0].isdigit() and l[2] in EVENTS]
        if not counts: return None
        count = sum(counts)
    done = int(re.search(r"transactions actually processed: (\d+)", run.stdout)[1])
    return count / max(done, 1)

with tempfile.TemporaryDirectory() as folder:
    servers = {}
    data = f"{folder}/pg"
    subprocess.run([f"{PG}/initdb", "-D", data, "-U", "reddb", "-A", "trust"], check=True, stdout=subprocess.DEVNULL)
    pg = subprocess.Popen([f"{PG}/postgres", "-D", data, "-p", "56390", "-k", folder, "-c", "shared_buffers=2GB", "-c", "max_wal_size=8GB", "-c", "max_connections=120"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    admin = psycopg2.connect(host="127.0.0.1", port=56390, user="reddb", dbname="postgres"); admin.autocommit = True
    admin.cursor().execute("CREATE DATABASE reddb"); admin.close()
    servers["postgresql"] = (56390, pg)
    for k, (name, red) in enumerate(a.split("=", 1) for a in sys.argv[5:]):
        port = 56400 + 10 * k; os.makedirs(f"{folder}/{name}")
        log = open(f"{os.environ.get('RUNNER_TEMP', folder)}/red-{name}.log", "wb")
        p = subprocess.Popen([os.path.abspath(red), "server", "--path", f"{folder}/{name}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{port}", "--http-bind", f"127.0.0.1:{port + 1}"], stdout=log, stderr=log)
        servers[name] = (port, p)
    for name, (port, p) in servers.items():
        wait(port); begin = time.monotonic(); fill(port, name == "postgresql")
        print(f"FILLED {name} in {time.monotonic() - begin:.0f} s", flush=True)
    bad = 0
    for title, (script, adds) in LOADS.items():
        open(f"{folder}/script.sql", "w").write(script)
        for clients in CLIENTS:
            rate, late, cost = {n: [] for n in servers}, {n: [] for n in servers}, {n: [] for n in servers}
            for turn in range(ROUNDS):
                names = list(servers); names = names[turn % len(names):] + names[:turn % len(names)]
                for name in names:
                    port, p = servers[name]; before, busy = one(port, "SELECT SUM(amount) FROM t"), cpu(p.pid)
                    run = subprocess.run([f"{PG}/pgbench", "-n", "-M", "simple", "-h", "127.0.0.1", "-p", str(port), "-U", "reddb", "-c", str(clients), "-j", str(min(clients, 2)), "-T", str(SECONDS), "-l", f"--log-prefix={folder}/{name}", "-f", f"{folder}/script.sql", "reddb"], capture_output=True, text=True, timeout=SECONDS + 600)
                    used = cpu(p.pid) - busy
                    found = re.search(r"transactions actually processed: (\d+)", run.stdout); tps = re.search(r"tps = ([\d.]+)", run.stdout)
                    done = int(found[1]) if found else 0
                    waits = []
                    for f in os.listdir(folder):
                        if re.fullmatch(rf"{re.escape(name)}\.\d+(\.\d+)?", f):
                            waits += [int(line.split()[2]) for line in open(f"{folder}/{f}")]; os.remove(f"{folder}/{f}")
                    grown = one(port, "SELECT SUM(amount) FROM t") - before
                    if run.returncode or grown != done * adds or "failed transactions: 0 (" not in run.stdout:
                        bad += 1
                        print(f"WRONG {name}, {title}, {clients} clients: {done} transactions, the sum grew by {grown}, expected {done * adds}; {run.stderr.strip()[-400:]}", flush=True)
                    if done:
                        waits.sort(); rate[name].append(float(tps[1])); late[name].append(waits[len(waits) * 99 // 100] / 1000 if waits else 0); cost[name].append(used / done * 1e6)
            each = {name: flushes(folder, name, port, p.pid, clients) for name, (port, p) in servers.items()}
            for name in servers:
                if rate[name]:
                    share = statistics.median(rate[name]) / statistics.median(rate["postgresql"] or [1])
                    print(f"HEAVY {title} | {clients} clients | {name}: {statistics.median(rate[name]):,.0f}/s ({min(rate[name]):,.0f} to {max(rate[name]):,.0f}), {100 * share:.0f}% of PostgreSQL, p99 {statistics.median(late[name]):.1f} ms, server CPU {statistics.median(cost[name]):.0f} us each, flushes per transaction {'?' if each[name] is None else format(each[name], '.2f')}", flush=True)
    for _, p in servers.values(): p.terminate()
print(f"RESULT done, {bad} wrong runs")
sys.exit(bad != 0)
