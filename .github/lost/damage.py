"""Make the two kinds of damage, then: does a replica have it, what repairs a
folder, what do a new UNIQUE index and a finding query say?"""
import os, subprocess, sys, tempfile, threading, time, urllib.request, collections
import psycopg2

RED = os.path.abspath(sys.argv[1])

def connect(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb")
    c.autocommit = True
    return c.cursor()

def start(folder, name, base, *more):
    os.makedirs(f"{folder}/{name}", exist_ok=True)
    log = open(os.environ["RUNNER_TEMP"] + f"/damage-{name}.log", "ab")
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/{name}/data.rdb", "--no-log-file",
                          "--pg-bind", f"127.0.0.1:{base}", "--http-bind", f"127.0.0.1:{base + 1}", "--grpc", "--grpc-bind", f"127.0.0.1:{base + 2}", *more],
                         stdout=log, stderr=log, env={**os.environ, "RED_BACKUP_ON_SHUTDOWN": "0", **({"RED_BACKEND": "fs", "RED_FS_PATH": f"{folder}/lease"} if "replica" in more else {})})
    for _ in range(300):
        try: connect(base); return p
        except psycopg2.Error: time.sleep(0.1)
        if p.poll() is not None: break
    raise SystemExit(f"{name} did not start")

def end(p):
    p.terminate()
    try: p.wait(60)
    except subprocess.TimeoutExpired: print("KILLED after 60 s"); p.kill(); p.wait()

def checkpoint(base):
    try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{base + 1}/checkpoint", method="POST", data=b""), timeout=60).read()
    except Exception as e: print("checkpoint:", str(e)[:150])

def say(cur, sql):
    try:
        cur.execute(sql)
        return cur.fetchall() if cur.description else cur.rowcount
    except psycopg2.Error as e: return str(e).split(chr(10))[0][:200]

def count(cur, sql):
    r = say(cur, sql); return len(r) if isinstance(r, list) else r

def look(when, base):
    cur = connect(base)
    hidden = []
    for i in range(20):
        f, x, v = count(cur, f"SELECT id FROM items WHERE id + 0 = {i}"), count(cur, f"SELECT id FROM items WHERE id = {i}"), count(cur, f"SELECT id FROM items WHERE v = {1000 + i}")
        if (f, x, v) != (1, 1, 1): hidden.append((i, f, x, v))
    twice = {i: count(cur, f"SELECT id FROM keys WHERE id + 0 = {i}") for i in range(4)}
    by = {i: count(cur, f"SELECT id FROM keys WHERE id = {i}") for i in range(4)}
    print(f"LOOK {when}: rows of items {count(cur, 'SELECT id FROM items')}; (id, full read, by id, by v) wrong for {len(hidden)}: {hidden[:4]}; keys by a full read {twice}, by the index {by}", flush=True)

def scenario(kind, folder, mode):
    print("=====", kind, flush=True)
    os.makedirs(f"{folder}/lease")
    P, R, N = 56100, 56200, 56300
    primary = start(folder, "p", P, *mode)
    replicas = kind == "with a replica"
    replica = start(folder, "r", R, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P + 2}") if replicas else None
    try:
        time.sleep(2)
        a, one, two = connect(P), connect(P), connect(P)
        for sql in ("CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER)", "CREATE UNIQUE INDEX items_id ON items (id)", "CREATE INDEX items_v ON items (v) USING BTREE",
                    "INSERT INTO items (id, v, owner) VALUES " + ", ".join(f"({i}, {1000 + i}, 1)" for i in range(200)),
                    "CREATE TABLE keys (id INTEGER, n INTEGER)", "CREATE UNIQUE INDEX keys_id ON keys (id)", "INSERT INTO keys (id, n) VALUES (0, 0), (1, 0), (2, 0), (3, 0)"):
            r = say(a, sql)
            if isinstance(r, str): print(sql[:60], r)
        checkpoint(P)
        for i in range(20):
            what = "UPDATE items SET owner = owner + 1 WHERE id = {}" if i % 2 else "DELETE FROM items WHERE id = {}"
            for cur in (one, two): say(cur, "BEGIN"); say(cur, what.format(i))
            say(one, "ROLLBACK"); say(two, "ROLLBACK")
        stop = threading.Event()
        def undo(k):
            cur = connect(P)
            while not stop.is_set(): say(cur, "BEGIN"); say(cur, f"UPDATE keys SET n = n + 1 WHERE id = {k}"); say(cur, "ROLLBACK")
        def insert(k):
            cur = connect(P)
            while not stop.is_set(): say(cur, f"INSERT INTO keys (id, n) VALUES ({k}, 0) ON CONFLICT (id) DO NOTHING")
        threads = [threading.Thread(target=f, args=(k,)) for f in (undo, insert) for k in range(4)]
        for t in threads: t.start()
        time.sleep(6); stop.set()
        for t in threads: t.join()
        time.sleep(5)
        look("primary", P)
        if replicas: look("replica", R)
        checkpoint(P); time.sleep(3); look("primary after one more checkpoint", P)
        if replicas:
            checkpoint(R); look("replica after one more checkpoint", R)
            new = start(folder, "n", N, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{P + 2}")
            time.sleep(8); look("a new replica", N); end(new)
        a = connect(P)
        print("FIND twice:", say(a, "SELECT id, COUNT(*) AS n FROM keys GROUP BY id HAVING COUNT(*) > 1"))
        print("FIND twice, full read forced:", say(a, "SELECT id + 0 AS k, COUNT(*) AS n FROM keys GROUP BY id + 0 HAVING COUNT(*) > 1"))
        print("FIND hidden:", say(a, "SELECT COUNT(*) FROM items"), say(a, "SELECT COUNT(*) FROM items WHERE id >= 0"), say(a, "SELECT COUNT(*) FROM items WHERE v >= 0"), say(a, "SELECT COUNT(*) FROM items WHERE v + 0 >= 0"))
        print("SECOND UNIQUE INDEX over duplicates:", say(a, "CREATE UNIQUE INDEX keys_again ON keys (id)"))
        print("SECOND INDEX on items:", say(a, "CREATE INDEX items_v2 ON items (v) USING BTREE")); look("primary after a second index on v", P)
        end(primary); primary = start(folder, "p", P, *mode); look("primary after a restart", P); checkpoint(P); look("and a checkpoint", P)
        a = connect(P)
        for sql in ("DROP INDEX items_v ON items", "DROP INDEX items_v2 ON items", "DROP INDEX items_id ON items", "CREATE UNIQUE INDEX items_id ON items (id)", "CREATE INDEX items_v ON items (v) USING BTREE", "DROP INDEX keys_id ON keys", "CREATE UNIQUE INDEX keys_id ON keys (id)"):
            print("REBUILD", sql, "->", say(a, sql))
        look("primary after a rebuild", P)
        print("INSERT of a key that is there twice, after the refused index:", say(a, "INSERT INTO keys (id, n) VALUES (0, 0)"))
        print("ROWS of key 1:", say(a, "SELECT red_entity_id, id, n FROM keys WHERE id + 0 = 1 LIMIT 5"))
        print("DELETE by number:", say(a, "SELECT * FROM keys WHERE id + 0 = 1 LIMIT 2"), [d[0] for d in a.description or []])
        if replicas: time.sleep(3); look("replica at the end", R)
    finally:
        for p in filter(None, (primary, replica)): end(p)

for kind, mode in (("on disk, alone", ["--bounded-disk-residency"]), ("with a replica", ["--role", "primary"])):
    with tempfile.TemporaryDirectory() as folder: scenario(kind, folder, mode)
print("RESULT done")
