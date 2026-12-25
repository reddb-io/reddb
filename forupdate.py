"""Clients that lock a row, look at it and change it. usage: forupdate.py PG_BIN NAME=RED ...
Part 1: two clients in a fixed order. Part 2: a counter and a stock with 1, 8 and 48 clients."""
import collections, multiprocessing as mp, os, random, re, statistics, subprocess, sys, tempfile, threading, time
import psycopg2

SECONDS = 8
LEVELS = (" ISOLATION LEVEL READ COMMITTED", " ISOLATION LEVEL REPEATABLE READ")

def disk_class(name, path):
    """The server times three writes at its start and chooses how it writes from them (B-1023)."""
    lines = [re.sub(r"\[[0-9;]*m", "", l) for l in open(path, errors="replace") if "storage_tier" in l]
    found = re.findall(r"(?:storage_tier|baseline_fsync_us|group_commit_window_us)\W+[\w.]+", lines[0]) if lines else []
    print(f"CLASS {name}: {', '.join(found) or 'not in the log'}", flush=True)

def connect(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb"); c.autocommit = True
    return c

def wait(port):
    for _ in range(600):
        try: connect(port).close(); return
        except psycopg2.Error: time.sleep(0.1)
    raise SystemExit(f"no server on {port}")

def short(e): return f"{e.pgcode} {(str(e).splitlines() or ['?'])[0][:110]}"

def amount(cur, table, row):
    cur.execute(f"SELECT * FROM {table} WHERE id = {row} FOR UPDATE")
    names = [d[0] for d in cur.description]; return int(cur.fetchone()[names.index("amount")])

def two(name, port, other):
    """A locks and looks, B wants the row, A changes it 0.5 s later and commits."""
    a, b = connect(port), connect(port); ca, cb = a.cursor(), b.cursor(); told = {}
    ca.execute("DELETE FROM pair"); ca.execute("INSERT INTO pair (id, amount) VALUES (1, 0)")
    ca.execute("BEGIN"); amount(ca, "pair", 1)
    def second():
        begin = time.monotonic()
        try: cb.execute(other); told["answer"] = f"ok, {cb.rowcount} rows"
        except psycopg2.Error as e: told["answer"] = short(e)
        told["time"] = time.monotonic() - begin
    t = threading.Thread(target=second); t.start(); time.sleep(0.5)
    begin = time.monotonic()
    try: ca.execute("UPDATE pair SET amount = 10 WHERE id = 1"); mine = f"ok, {ca.rowcount} rows"
    except psycopg2.Error as e: mine = short(e)
    took = time.monotonic() - begin
    try: ca.execute("COMMIT" if mine.startswith("ok") else "ROLLBACK")
    except psycopg2.Error as e: mine += f", COMMIT: {short(e)}"
    t.join(); cb.execute("SELECT amount FROM pair WHERE id = 1"); rows = cb.fetchall()
    print(f"TWO {name} | B: {other} | A's UPDATE took {took:.2f} s ({mine}) | B took {told['time']:.2f} s ({told['answer']}) | rows at the end {rows}", flush=True)
    a.close(); b.close()

def client(port, k, rows, look, level, start, stop, out):
    random.seed(k); c = connect(port); cur = c.cursor(); done, waits, errors = 0, [], collections.Counter()
    start.wait()
    while time.monotonic() < stop.value:
        row = random.randrange(rows); begin = time.monotonic()
        try:
            cur.execute("BEGIN" + level)
            if look: cur.execute(f"UPDATE stock SET amount = {amount(cur, 'stock', row) + 1} WHERE id = {row}")
            else: cur.execute(f"UPDATE stock SET amount = amount + 1 WHERE id = {row}")
            cur.execute("COMMIT"); done += 1; waits.append(time.monotonic() - begin)
        except psycopg2.Error as e:
            errors[short(e)] += 1
            try: cur.execute("ROLLBACK")
            except psycopg2.Error: c = connect(port); cur = c.cursor()
    out.put((done, waits, errors)); c.close()

def many(name, port, clients, rows, look, level):
    c = connect(port); cur = c.cursor(); cur.execute("DELETE FROM stock")
    cur.execute("INSERT INTO stock (id, amount) VALUES " + ", ".join(f"({i}, 0)" for i in range(rows)))
    start, stop, out = mp.Event(), mp.Value("d", 0), mp.Queue()
    ps = [mp.Process(target=client, args=(port, k, rows, look, level, start, stop, out)) for k in range(clients)]
    for p in ps: p.start()
    time.sleep(1.5); begin = time.monotonic(); stop.value = begin + SECONDS; start.set()
    got = [out.get(timeout=120) for _ in ps]; took = time.monotonic() - begin
    for p in ps: p.join()
    done = sum(g[0] for g in got); waits = sorted(w for g in got for w in g[1]) or [0]
    errors = sum((g[2] for g in got), collections.Counter())
    cur.execute("SELECT SUM(amount) FROM stock"); total = int(cur.fetchone()[0] or 0); c.close()
    kind = "lock, look, change" if look else "UPDATE amount + 1"
    kind += f", BEGIN{level}"
    right = "right" if total == done else f"WRONG, {done} confirmed"
    print(f"MANY {name} | {clients} clients, {rows} rows, {kind}: {done / took:,.0f}/s, median {statistics.median(waits) * 1e3:.1f} ms, p99 {waits[len(waits) * 99 // 100] * 1e3:.0f} ms, longest {waits[-1] * 1e3:.0f} ms, {sum(errors.values())} errors, sum {total} {right}", flush=True)
    for text, n in errors.most_common(4): print(f"  ERROR {name} {n} times: {text}", flush=True)

if __name__ == "__main__":
    pg = sys.argv[1]
    with tempfile.TemporaryDirectory() as folder:
        data = f"{folder}/pg"; servers = {"postgresql": 56390}; quiet = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run([f"{pg}/initdb", "-D", data, "-U", "reddb", "-A", "trust"], check=True, stdout=subprocess.DEVNULL)
        processes = [subprocess.Popen([f"{pg}/postgres", "-D", data, "-p", "56390", "-k", folder, "-c", "max_connections=120"], **quiet)]; time.sleep(3)
        admin = psycopg2.connect(host="127.0.0.1", port=56390, user="reddb", dbname="postgres"); admin.autocommit = True
        admin.cursor().execute("CREATE DATABASE reddb"); admin.close()
        for k, (name, red) in enumerate(a.split("=", 1) for a in sys.argv[2:]):
            port = servers[name] = 56400 + 10 * k; os.makedirs(f"{folder}/{name}")
            processes.append(subprocess.Popen([os.path.abspath(red), "server", "--path", f"{folder}/{name}/data.rdb", "--no-log-file", "--pg-bind", f"127.0.0.1:{port}", "--http-bind", f"127.0.0.1:{port + 1}"], stdout=open(f"{folder}/{name}.log", "wb"), stderr=subprocess.STDOUT))
        for name, port in servers.items():
            wait(port)
            if name != "postgresql": disk_class(name, f"{folder}/{name}.log")
            setup = connect(port); cur = setup.cursor()
            for table in ("pair", "stock"): cur.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)")
            setup.close()
            # What a client gets that names no level, and whether it can choose one.
            for sql in ("SHOW transaction_isolation", "SHOW default_transaction_isolation", "SET default_transaction_isolation = 'read committed'", "SHOW default_transaction_isolation", "BEGIN", "SHOW transaction_isolation", "COMMIT", "SET default_transaction_isolation = 'repeatable read'", "BEGIN", "SHOW transaction_isolation", "COMMIT"):
                c = connect(port) if sql == "SHOW transaction_isolation" and "asked" not in vars() else asked; asked = c; q = c.cursor()
                try: q.execute(sql); print(f"LEVEL {name} | {sql}: {q.fetchall() if q.description else 'ok'}", flush=True)
                except psycopg2.Error as e: print(f"LEVEL {name} | {sql}: ERROR {short(e)}", flush=True)
            asked.close(); del asked
            for other in ("UPDATE pair SET amount = 1 WHERE id = 1", "UPDATE pair SET amount = amount + 1 WHERE amount >= 0", "DELETE FROM pair WHERE id = 1"):
                for _ in range(2): two(name, port, other)
        for look in (True, False):
            for rows in (1, 20):
                for clients in (1, 8, 48):
                    for level in LEVELS:
                        for name, port in servers.items(): many(name, port, clients, rows, look, level)
        for p in processes: p.terminate()
    print("RESULT done", flush=True)
