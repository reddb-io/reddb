"""One writer frees or takes a unique key and is still open. What does another
INSERT of that key get, and what is stored after the end?
usage: open.py <red> <name>"""
import os, subprocess, sys, tempfile, threading, time, urllib.request
import psycopg2

RED, ARM = os.path.abspath(sys.argv[1]), sys.argv[2]
PG, HTTP = 55432, 55000

def connect():
    c = psycopg2.connect(host="127.0.0.1", port=PG, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()

def say(cur, sql):
    try:
        cur.execute(sql); return f"{cur.rowcount} rows"
    except psycopg2.Error as e: return f"error {e.pgcode}: " + str(e).split("\n")[0][:170]

def rows(cur, sql):
    cur.execute(sql); return cur.fetchall()

class Later:
    """A statement in its own thread: whether it waits, and its answer."""
    def __init__(self, cur, sql):
        self.answer, self.began = None, time.monotonic()
        def run(): self.answer = say(cur, sql); self.took = time.monotonic() - self.began
        self.thread = threading.Thread(target=run, daemon=True); self.thread.start(); self.thread.join(1.0)
        self.waited = self.thread.is_alive()
    def end(self):
        self.thread.join(60)
        return "HANGS after 60 s" if self.thread.is_alive() else ("waited, then " if self.waited else "at once: ") + self.answer

def server(folder, on_disk):
    log = open(os.environ["RUNNER_TEMP"] + f"/open-{ARM}.log", "ab")
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/data.rdb", *(["--bounded-disk-residency"] if on_disk else []), "--pg-bind", f"127.0.0.1:{PG}", "--http-bind", f"127.0.0.1:{HTTP}", "--no-log-file"], stdout=log, stderr=log)
    for _ in range(300):
        try: connect(); return p
        except psycopg2.Error: time.sleep(0.1)
        if p.poll() is not None: break
    raise SystemExit("the server did not start")

FIRST = {"DELETE": "DELETE FROM t WHERE id = {i}", "UPDATE of the key": "UPDATE t SET id = {i} + 100000 WHERE id = {i}", "INSERT": "INSERT INTO t (id, v) VALUES ({i}, 1)"}
SECOND = {"INSERT": "INSERT INTO t (id, v) VALUES ({i}, 2)", "DO NOTHING": "INSERT INTO t (id, v) VALUES ({i}, 2) ON CONFLICT (id) DO NOTHING", "DO UPDATE": "INSERT INTO t (id, v) VALUES ({i}, 2) ON CONFLICT (id) DO UPDATE SET v = 3"}
wrong = total = 0
for on_disk in (False, True):
    for kind in ("BTREE", "HASH", "PRIMARY KEY"):
        with tempfile.TemporaryDirectory() as folder:
            p = server(folder, on_disk)
            try:
                look, one, two = connect(), connect(), connect()
                look.execute(f"CREATE TABLE t (id INTEGER{' PRIMARY KEY' if kind == 'PRIMARY KEY' else ''}, v INTEGER)")
                if kind != "PRIMARY KEY": look.execute(f"CREATE UNIQUE INDEX t_id ON t (id) USING {kind}")
                look.execute("INSERT INTO t (id, v) VALUES " + ", ".join(f"({i}, 0)" for i in range(100)))
                if on_disk: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", method="POST", data=b""), timeout=60).read()
                i = -1
                for first, a in FIRST.items():
                    for second, b in SECOND.items():
                        for end in ("ROLLBACK", "COMMIT"):
                            i += 1
                            k = i + (1000 if first == "INSERT" else 0)
                            say(one, "BEGIN"); did = say(one, a.format(i=k))
                            later = Later(two, b.format(i=k)); say(one, end); answer = later.end()
                            stored = rows(look, f"SELECT id, v FROM t WHERE id + 0 = {k}"); found = rows(look, f"SELECT id, v FROM t WHERE id = {k}")
                            lost = did == "1 rows" and end == "ROLLBACK" and first != "INSERT" and not stored
                            bad = len(stored) > 1 or sorted(stored) != sorted(found) or lost
                            total += 1; wrong += bad
                            print(f"{'WRONG' if bad else 'right'} {ARM} | {'disk' if on_disk else 'memory'} {kind} | {first} ({did}), {second}, {end} | second: {answer} | v of the stored rows {[v for _, v in stored]}, by the index {[v for _, v in found]}", flush=True)
                # Two open transactions that each want the key of the other.
                for first in FIRST:
                    i += 2; x, y = (i, i + 1) if first != "INSERT" else (i + 1000, i + 1001)
                    for cur in (one, two): say(cur, "BEGIN")
                    say(one, FIRST[first].format(i=x)); say(two, FIRST[first].format(i=y))
                    q = Later(one, SECOND["INSERT"].format(i=y)); r = Later(two, SECOND["INSERT"].format(i=x))
                    print(f"CROSS {ARM} | {'disk' if on_disk else 'memory'} {kind} | {first} each, then INSERT of the other's key | one: {q.end()} | two: {r.end()}", flush=True)
                    for cur in (one, two): say(cur, "ROLLBACK")
                    n = [len(rows(look, f"SELECT id FROM t WHERE id + 0 = {z}")) for z in (x, y)]
                    bad = max(n) > 1; total += 1; wrong += bad
                    if bad: print(f"WRONG {ARM} cross: rows per key {n}", flush=True)
            finally:
                p.kill(); p.wait()
print(f"RESULT {ARM}: {wrong} of {total} cases wrong", flush=True)
