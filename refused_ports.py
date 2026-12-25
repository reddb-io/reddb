"""BEGIN, an UPDATE that is refused in its last row, COMMIT: how many rows are changed afterwards?   refused_ports.py PROGRAM
Over HTTP (one request for each statement, and all in one), RedWire (JavaScript client) and the PostgreSQL port."""
import json, os, subprocess, sys, tempfile, time, urllib.error, urllib.request
import psycopg2

RED, PORT, ROWS = os.path.abspath(sys.argv[1]), 56800, 20_000
CLIENT = os.path.abspath("drivers/js-client/src/index.js")
folder = tempfile.mkdtemp(); out = open(os.path.join(folder, "out"), "w")
server = subprocess.Popen([RED, "server", "--path", os.path.join(folder, "data.rdb"), "--no-log-file", "--pg-bind", f"127.0.0.1:{PORT}",
                           "--http-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], stdout=out, stderr=out)


def cursor():
    c = psycopg2.connect(host="127.0.0.1", port=PORT, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()


begin = time.monotonic()
while True:
    try: sql = cursor(); break
    except psycopg2.Error as error:
        if server.poll() is not None or time.monotonic() - begin > 60: raise SystemExit(f"FAILED: no start {error}\n" + open(out.name).read()[-3000:])
        time.sleep(0.2)


def http(text):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT + 1}/query", data=json.dumps({"query": text}).encode(), method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as answer: return f"{answer.status} {answer.read()[:120]}"
    except urllib.error.HTTPError as error: return f"{error.code} {error.read()[:160]}"


def pg(texts):
    cur, answers = cursor(), []
    for text in texts:
        try: cur.execute(text); answers.append(cur.statusmessage)
        except psycopg2.Error as error: answers.append(f"{error.pgcode} {str(error).splitlines()[0][:90]}")
    cur.connection.close(); return answers


def redwire(texts):
    script = f"""import {{ connect }} from {json.dumps(CLIENT)}
const begin = Date.now(), note = (text) => process.stderr.write((Date.now() - begin) + ' ms ' + text + String.fromCharCode(10))
const db = await connect('red://127.0.0.1:{PORT + 2}')
const out = []
for (const text of {json.dumps(texts)}) {{
  note('send ' + text.slice(0, 20)); try {{ const a = await db.query(text); note('answered'); out.push('OK ' + JSON.stringify(a).slice(0, 90)) }} catch (e) {{ out.push((e.code ?? '') + ' ' + String(e.message).slice(0, 90)) }}
}}
console.log(JSON.stringify(out)); note('close'); await db.close(); note('closed')"""
    with open(os.path.join(folder, "node"), "w+") as log:
        node = subprocess.Popen(["node", "--input-type=module", "-e", script], stdout=subprocess.PIPE, stderr=log, text=True)
        try: answer = node.communicate(timeout=60)[0].strip()
        except subprocess.TimeoutExpired:
            stacks(); node.kill(); answer = "HANGS"
        log.seek(0); return f"{answer or 'FAILED'} | {' / '.join(log.read().splitlines())[:600]}"


def stacks():
    """Where every thread of the server is, once."""
    text = subprocess.run(["sudo", "gdb", "-p", str(server.pid), "-batch", "-ex", "thread apply all bt 40"], capture_output=True, text=True).stdout
    parts = [part for part in text.split("\nThread ") if "reddb" in part]
    parts.sort(key=lambda part: not any(word in part for word in ("rollback", "revive", "checkpoint", "undo")))
    print(f"STACK {len(parts)} threads in the program, {len(text)} characters")
    for part in parts[:10]: print("STACK " + "\nSTACK ".join(line[:230] for line in part.splitlines()[:45]))


number = 0
def table():
    global number
    number += 1; name = f"t{number}"
    sql.execute(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, v INTEGER, one INTEGER UNIQUE)")
    for first in range(0, ROWS, 1000): sql.execute(f"INSERT INTO {name} (id, v, one) VALUES " + ", ".join(f"({i}, 0, {i})" for i in range(first, first + 1000)))
    return name


def changed(name):
    sql.execute(f"SELECT COUNT(*) FROM {name} WHERE v = 1"); return sql.fetchone()[0]


for port in ("PostgreSQL", "RedWire", "HTTP, one request each"):
    for end in ("COMMIT", "ROLLBACK", "ROLLBACK"):
        name = table()
        texts = ["BEGIN", f"UPDATE {name} SET v = v + 1, one = CASE WHEN id = {ROWS - 1} THEN 100000 ELSE one + 100000 END", end]
        if port.startswith("HTTP, one request each"): answer = [http(text) for text in texts]
        elif port == "RedWire": answer = redwire(texts)
        else: answer = pg(texts)
        print(f"RESULT PORT {port}|{end}|rows changed for everybody {changed(name)} of {ROWS}|{answer}", flush=True)
name = table()
print(f"RESULT PORT HTTP, no transaction|-|rows changed {changed(name) if not http(f'UPDATE {name} SET v = v + 1, one = CASE WHEN id = {ROWS - 1} THEN 100000 ELSE one + 100000 END').startswith('200') else 'accepted'}")
server.terminate(); server.wait(60)
print("RESULT ports done")
