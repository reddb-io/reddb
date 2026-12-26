"""A statement without a transaction that is refused in its last row: what is stored?   refused_alone.py name=PROGRAM...
    ports       the UPDATE over HTTP, RedWire and the PostgreSQL port
    statements  the other statements that write many rows, over HTTP
    kills       kill -9 in the middle of the statement, then a start"""
import json, os, random, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
import psycopg2

PROGRAMS = dict(a.split("=", 1) for a in sys.argv[1:])
PORT, ROWS, CLIENT = 56900, 2_000, os.path.abspath("drivers/js-client/src/index.js")
bad = []


def cursor():
    c = psycopg2.connect(host="127.0.0.1", port=PORT, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()


class Server:
    def __init__(self, program):
        self.program, self.folder = os.path.abspath(program), tempfile.mkdtemp(); self.start()
    def start(self):
        self.out = open(os.path.join(self.folder, "out"), "a")
        self.run = subprocess.Popen([self.program, "server", "--path", os.path.join(self.folder, "data.rdb"), "--no-log-file", "--pg-bind", f"127.0.0.1:{PORT}",
                                     "--http-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], stdout=self.out, stderr=self.out)
        begin = time.monotonic()
        while True:
            try: self.sql = cursor(); return
            except psycopg2.Error as error:
                if self.run.poll() is not None or time.monotonic() - begin > 120: raise SystemExit(f"FAILED: no start {error}\n" + open(self.out.name).read()[-3000:])
                time.sleep(0.1)
    def kill(self): self.run.kill(); self.run.wait(60)
    def stop(self): self.run.terminate(); self.run.wait(120)
    def one(self, text): self.sql.execute(text); return int(self.sql.fetchone()[0])


def http(text, timeout=180):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT + 1}/query", data=json.dumps({"query": text}).encode(), method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as answer: return f"{answer.status} {answer.read()[:120].decode()}"
    except urllib.error.HTTPError as error: return f"{error.code} {error.read()[:200].decode()}"
    except OSError as error: return f"lost {error}"


def postgres(text):
    cur = cursor()
    try: cur.execute(text); return f"200 {cur.statusmessage}"
    except psycopg2.Error as error: return f"{error.pgcode} {(str(error).splitlines() or [''])[0][:120]}"
    finally: cur.connection.close()


def redwire(text):
    script = f"""import {{ connect }} from {json.dumps(CLIENT)}
const db = await connect('red://127.0.0.1:{PORT + 2}')
try {{ await db.query({json.dumps(text)}); console.log('200') }} catch (e) {{ console.log(e.code + ' ' + String(e.message).slice(0, 120)) }}
process.exit(0)"""
    done = subprocess.run(["node", "--input-type=module", "-e", script], capture_output=True, text=True, timeout=180)
    return done.stdout.strip() or "FAILED " + done.stderr[-300:]


number = 0
def table(server, rows=ROWS):
    global number
    number += 1; name = f"t{number}"
    server.sql.execute(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, v INTEGER, one INTEGER UNIQUE)")
    for first in range(0, rows, 1000): server.sql.execute(f"INSERT INTO {name} (id, v, one) VALUES " + ", ".join(f"({i}, 0, {i})" for i in range(first, first + 1000)))
    return name


def update(name, rows=ROWS): return f"UPDATE {name} SET v = v + 1, one = CASE WHEN id = {rows - 1} THEN 10000000 ELSE one + 10000000 END"


def many(first, rows, last): return ", ".join(f"({last if i == rows - 1 else first + i}, 1, {first + i})" for i in range(rows))


def report(which, what, stored, of, answer):
    say = f"RESULT {which}|{what}|{stored:,} of {of:,} stored|{answer}"
    print(say, flush=True)
    if answer.startswith("200"): bad.append("not refused: " + say)
    if stored and which == "new" and what.startswith("UPDATE"): bad.append(say)


for which, program in PROGRAMS.items():
    server = Server(program)
    for port, send in (("HTTP", http), ("RedWire", redwire), ("PostgreSQL", postgres)):
        name = table(server); answer = send(update(name))
        report(which, f"UPDATE over {port}", server.one(f"SELECT COUNT(*) FROM {name} WHERE v = 1"), ROWS, answer)
    # The other statements.
    name = table(server); child = f"child_{name}"
    server.sql.execute(f"CREATE TABLE {child} (id INTEGER PRIMARY KEY, up INTEGER, FOREIGN KEY (up) REFERENCES {name} (id))")
    server.sql.execute(f"INSERT INTO {child} (id, up) VALUES (1, {ROWS - 1})")
    answer = http(f"DELETE FROM {name}")
    report(which, "DELETE, the last row is needed by a FOREIGN KEY", ROWS - server.one(f"SELECT COUNT(*) FROM {name}"), ROWS, answer)
    more = f"more{number}"; server.sql.execute(f"CREATE TABLE {more} (id INTEGER, v INTEGER, one INTEGER)")
    for first in range(0, ROWS, 1000): server.sql.execute(f"INSERT INTO {more} (id, v, one) VALUES " + many(1_000_000 + first, 1000, 5 if first == ROWS - 1000 else 1_000_999 + first))
    count = lambda name: server.one(f"SELECT COUNT(*) FROM {name} WHERE v = 1")
    name = table(server); answer = http(f"INSERT INTO {name} (id, v, one) SELECT id, v, one FROM {more} ORDER BY one")
    report(which, "INSERT … SELECT, the last key exists", count(name), ROWS, answer)
    name = table(server); answer = http(f"INSERT INTO {name} (id, v, one) VALUES " + many(1_000_000, 10_000, 5))
    report(which, "INSERT of 10,000 rows, the last key exists", count(name), 10_000, answer)
    name = table(server); answer = http(f"INSERT INTO {name} (id, v, one) VALUES " + many(1_000_000, 10_000, 1_009_999)[:-len("(1009999, 1, 1009999)")] + "(1009999, 1, 5) ON CONFLICT (id) DO UPDATE SET v = 1")
    report(which, "upsert, 10,000 new rows, the last value exists", count(name), 10_000, answer)
    name = table(server, 10_000); answer = http(f"INSERT INTO {name} (id, v, one) VALUES " + ", ".join(f"({i}, 1, {i})" for i in range(9_999)) + f", (2000000, 1, 5) ON CONFLICT (id) DO UPDATE SET v = 1")
    report(which, "upsert, 9,999 existing rows, the last value exists", count(name), 10_000, answer)
    file = os.path.join(server.folder, "rows.csv")
    with open(file, "w") as out: out.write("id,v,one\n" + "".join(f"{5 if i == 9_999 else 1_000_000 + i},1,{1_000_000 + i}\n" for i in range(10_000)))
    name = table(server); answer = http(f"COPY {name} FROM '{file}' WITH (HEADER = true)")
    report(which, "COPY of 10,000 rows, the last key exists", count(name), 10_000, answer)
    # Kills. A good statement may be there as a whole; a refused one never.
    BIG = 20_000; name = table(server, BIG); chance = random.Random(7)
    for refused in (False, True):
        text = update(name, BIG) if refused else f"UPDATE {name} SET v = v + 1"
        begin = time.monotonic(); answer = http(text); whole = time.monotonic() - begin
        halves = 0
        for turn in range(4):
            server.sql.execute(f"SELECT v, COUNT(*) FROM {name} GROUP BY v"); before = sorted((int(v), int(n)) for v, n in server.sql.fetchall())
            answers = []; client = threading.Thread(target=lambda: answers.append(http(text))); client.start()
            time.sleep(whole * chance.uniform(0.15, 1.05)); server.kill(); client.join(200); server.start()
            server.sql.execute(f"SELECT v, COUNT(*) FROM {name} GROUP BY v"); after = sorted((int(v), int(n)) for v, n in server.sql.fetchall())
            next_ = sorted((v + 1, n) for v, n in before)
            good = after == before or (not refused and after == next_)
            halves += not good
            print(f"RESULT {which}|kill, {'refused' if refused else 'good'} UPDATE of {BIG:,}|turn {turn}|before {before[:4]} after {after[:4]}|{answers[0][:50] if answers else '?'}|{'right' if good else 'PART'}", flush=True)
        if halves and which == "new": bad.append(f"kill, refused {refused}: {halves} times a part")
    server.stop()
print("\n".join("BAD " + b for b in bad) or "RESULT all as expected")
print("RESULT done")
sys.exit(bool(bad))
