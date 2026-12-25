"""8 writers with short transactions, then every value by the index and by a
full read. And inserts of a key whose UPDATE is being rolled back."""
import multiprocessing as mp, os, random, subprocess, sys, tempfile, time, urllib.request, collections
import psycopg2

RED, ARM, ROUNDS = sys.argv[1], sys.argv[2], int(sys.argv[3])
PG, HTTP = 55432, 55000

def connect():
    c = psycopg2.connect(host="127.0.0.1", port=PG, user="reddb", dbname="reddb")
    c.autocommit = True
    return c.cursor()

def write(cur, sql):
    """Whether another writer won."""
    try:
        cur.execute(sql); return False
    except psycopg2.Error as e:
        if "conflict" in str(e).lower(): return True
        raise RuntimeError(f"{sql}: {e}")

def rows(cur, sql):
    cur.execute(sql); return sorted(int(r[0]) for r in cur.fetchall())

def checkpoint():
    urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", method="POST", data=b""), timeout=60).read()

def writer(seed, w, count):
    cur, r, new = connect(), random.Random(seed * 100 + w), 10_000 * (w + 1)
    for _ in range(count):
        write(cur, "BEGIN"); saved = False
        for _ in range(2 + r.randrange(5)):
            i = r.randrange(300) if r.randrange(5) == 0 else r.randrange(37) * 8 + w
            k, a, b = r.randrange(12), r.randrange(12), r.randrange(12)
            if k < 5: sql = f"UPDATE items SET owner = owner + 1 WHERE id = {i}"
            elif k == 5: sql = f"UPDATE items SET owner = owner + 1 WHERE v = {a} AND id < 60"
            elif k < 8: sql = f"UPDATE items SET v = {b} WHERE id = {i}"
            elif k == 8: sql = f"DELETE FROM items WHERE id = {i}"
            elif k == 9: new += 1; sql = f"INSERT INTO items (id, v, owner) VALUES ({new}, {b}, 1)"
            elif saved: sql = "ROLLBACK TO SAVEPOINT s"
            else: sql = "SAVEPOINT s"; saved = True
            if write(cur, sql): break
        if r.randrange(4) == 0 or write(cur, "COMMIT"):
            try: cur.execute("ROLLBACK")
            except psycopg2.Error: pass

def other(seed, stop):
    cur, r = connect(), random.Random(seed)
    while not stop.is_set():
        i, k = r.randrange(300), r.randrange(8)
        if k == 0: write(cur, f"DELETE FROM items WHERE id = {i}")
        elif k == 1: write(cur, f"UPDATE items SET v = {i % 12} WHERE id = {i}")
        elif k < 5: checkpoint()
        else: write(cur, f"UPDATE items SET owner = owner + 1 WHERE id = {i}")
        time.sleep(0.002)

def undoer(key, stop):
    cur = connect()
    while not stop.is_set():
        write(cur, "BEGIN"); write(cur, f"UPDATE keys SET n = n + 1 WHERE id = {key}")
        try: cur.execute("ROLLBACK")
        except psycopg2.Error: pass

def inserter(key, stop, stored):
    cur = connect()
    while not stop.is_set():
        try:
            cur.execute(f"INSERT INTO keys (id, n) VALUES ({key}, 0) ON CONFLICT (id) DO NOTHING")
            if cur.rowcount: 
                with stored.get_lock(): stored.value += cur.rowcount
        except psycopg2.Error as e:
            if "conflict" not in str(e).lower() and "duplicate" not in str(e).lower(): raise

def start(folder, log):
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--pg-bind", f"127.0.0.1:{PG}",
                          "--http-bind", f"127.0.0.1:{HTTP}", "--no-log-file"], stdout=log, stderr=log)
    for _ in range(300):
        try: connect(); return p
        except psycopg2.Error: time.sleep(0.1)
        if p.poll() is not None: break
    raise SystemExit("the server did not start")

def join(procs):
    for p in procs: p.join(300)
    bad = [p.exitcode for p in procs if p.exitcode != 0]
    if bad: print("WRITER ENDED WITH", bad, flush=True)

def pairs(method):
    """Two writers change one row, in every order of their statements and ends."""
    with tempfile.TemporaryDirectory() as folder, open(os.environ["RUNNER_TEMP"] + f"/{ARM}.log", "ab") as log:
        server = start(folder, log)
        try:
            look, one, two = connect(), connect(), connect()
            for sql in ("CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER)", "CREATE UNIQUE INDEX items_id ON items (id)",
                        f"CREATE INDEX items_v ON items (v) USING {method}",
                        "INSERT INTO items (id, v, owner) VALUES " + ", ".join(f"({i}, {i % 30}, 1)" for i in range(150))):
                look.execute(sql)
            checkpoint()
            change = {"owner": "UPDATE items SET owner = owner + 1 WHERE id = {}", "key": "UPDATE items SET v = 200 WHERE id = {}", "delete": "DELETE FROM items WHERE id = {}"}
            def say(cur, sql):
                try: cur.execute(sql); return str(cur.rowcount)
                except psycopg2.Error as e: return str(e).split(chr(10))[0][:90]
            i = wrong = 0
            for first in change:
                for second in change:
                    for ends in ("", "2C", "2R", "2C 3C", "2C 3R", "2R 3C", "2R 3R", "3C 2C", "3C 2R", "3R 2C", "3R 2R"):
                        say(one, "BEGIN"); story = [say(one, change[first].format(i))]
                        if len(ends) > 2: say(two, "BEGIN")
                        if ends: story.append(say(two, change[second].format(i)))
                        for e in ends.split(): story.append(say(one if e[0] == "2" else two, "COMMIT" if e[1] == "C" else "ROLLBACK"))
                        say(one, "ROLLBACK"); say(two, "ROLLBACK")
                        n, by_id = len(rows(look, f"SELECT id FROM items WHERE id + 0 = {i}")), len(rows(look, f"SELECT id FROM items WHERE id = {i}"))
                        by_v = sum(rows(look, f"SELECT id FROM items WHERE v = {v}").count(i) for v in {i % 30, 200})
                        if n > 1 or by_id != n or by_v != n:
                            wrong += 1
                            again = say(look, f"INSERT INTO items (id, v, owner) VALUES ({i}, 1, 1)")
                            after = len(rows(look, f"SELECT id FROM items WHERE id + 0 = {i}"))
                            print(f"PAIR {ARM} {method} {first}, {second}, ends {ends!r}: {n} rows, {by_id} by id, {by_v} by v; {story}; then INSERT of the same id: {again}, {after} rows with it", flush=True)
                        i += 1
            print(f"PAIRS {ARM} {method}: {wrong} of {i} cases wrong", flush=True)
        finally:
            server.terminate()
            try: server.wait(30)
            except subprocess.TimeoutExpired: server.kill(); server.wait()

for method in ("BTREE", "HASH"): pairs(method)

lost_rounds = extra_rounds = 0
for seed in range(ROUNDS):
    for method in ("BTREE", "HASH"):
        with tempfile.TemporaryDirectory() as folder, open(os.environ["RUNNER_TEMP"] + f"/{ARM}.log", "ab") as log:
            server = start(folder, log)
            try:
                cur = connect()
                for sql in ("CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER, org TEXT)", "CREATE UNIQUE INDEX items_id ON items (id)",
                            f"CREATE INDEX items_v ON items (v) USING {method}",
                            "INSERT INTO items (id, v, owner, org) VALUES " + ", ".join(f"({i}, {i % 30}, {i % 4}, 'org{i % 4}')" for i in range(300)),
                            "CREATE TABLE keys (id INTEGER, n INTEGER)", "CREATE UNIQUE INDEX keys_id ON keys (id)",
                            "INSERT INTO keys (id, n) VALUES (0, 0), (1, 0), (2, 0), (3, 0)"):
                    cur.execute(sql)
                checkpoint()
                stop = mp.Event()
                more = mp.Process(target=other, args=(seed, stop)); more.start()
                procs = [mp.Process(target=writer, args=(seed, w, 60)) for w in range(8)]
                for p in procs: p.start()
                join(procs); stop.set(); join([more])
                missing, too_many, plan = [], [], 0
                for v in range(30):
                    every, found = rows(cur, f"SELECT id FROM items WHERE v + 0 = {v}"), rows(cur, f"SELECT id FROM items WHERE v = {v}")
                    missing += [(v, i) for i in every if i not in found]; too_many += [(v, i) for i in found if i not in every]
                    twice = [i for i, n in collections.Counter(every).items() if n > 1]
                    if twice: print(f"TWICE {ARM} seed {seed} {method}: {twice}", flush=True)
                ids = rows(cur, "SELECT id FROM items WHERE id + 0 >= 0"); by_id = [i for i in ids if rows(cur, f"SELECT id FROM items WHERE id = {i}") != [i]]
                lost_rounds += bool(missing or by_id)
                print(f"LOST {ARM} seed {seed} {method}: {len(ids)} rows, missing by v {missing}, too many {too_many}, wrong by id {by_id}", flush=True)
                if missing:
                    checkpoint(); print("  after another checkpoint:", [(v, i) for v, i in missing if i not in rows(cur, f"SELECT id FROM items WHERE v = {v}")], flush=True)
                if method == "BTREE":
                    stop, stored = mp.Event(), mp.Value("i", 0)
                    procs = [mp.Process(target=undoer, args=(k, stop)) for k in range(4)] + [mp.Process(target=inserter, args=(k, stop, stored)) for k in range(4)]
                    for p in procs: p.start()
                    time.sleep(6); stop.set(); join(procs)
                    n = collections.Counter(rows(cur, "SELECT id FROM keys WHERE id + 0 >= 0"))
                    extra_rounds += any(c != 1 for c in n.values())
                    print(f"UNIQUE {ARM} seed {seed}: {stored.value} inserts said stored; rows per key {dict(sorted(n.items()))}", flush=True)
            finally:
                server.terminate()
                try: server.wait(30)
                except subprocess.TimeoutExpired: server.kill(); server.wait()
print(f"RESULT {ARM}: rounds with lost entries {lost_rounds} of {2 * ROUNDS}; rounds with a key stored twice {extra_rounds} of {ROUNDS}", flush=True)
