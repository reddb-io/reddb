"""kept_folder.py NEW OLD FOLDER

FOLDER is a database whose stored vector index names a page of a table after a
power cut. OLD cannot save it. NEW must save it, twice, and again after a kill
and after a clean stop, with the rows and search answers that OLD reads.
"""
import atexit, json, pathlib, shutil, signal, subprocess, sys, time, urllib.error, urllib.request

new, old, folder = sys.argv[1:]
AT = "127.0.0.1:47611"


def post(path, body):
    request = urllib.request.Request(f"http://{AT}{path}", json.dumps(body).encode(), {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()
    except OSError as error:
        return 0, repr(error)


def query(sql):
    return post("/query", {"query": sql})


class Server:
    def __init__(self, binary, copy):
        self.log = open(f"{copy}.log", "a")
        self.process = subprocess.Popen([binary, "server", "--path", f"{copy}/data.rdb", "--http-bind", AT], stdout=self.log, stderr=subprocess.STDOUT)
        atexit.register(self.process.kill)
        for _ in range(240):
            time.sleep(0.5)
            assert self.process.poll() is None, f"the start ended with {self.process.returncode}"
            if query("SELECT 1")[0] == 200:
                return
        raise SystemExit("no start")

    def end(self, how):
        self.process.send_signal(how)
        self.process.wait(120)
        self.log.close()


def rows(sql):
    status, text = query(sql)
    assert status == 200, (sql, status, text[:400])
    answer = json.loads(text)
    found = answer.get("result", {}).get("records", answer.get("rows"))
    assert found is not None, text[:400]
    return found


def values(found, name):
    return [one.get("values", one).get(name) for one in found]


def state():
    items = rows("SELECT id, owner, ver, v, note FROM item ORDER BY id LIMIT 1000000")
    items = [tuple(one.get("values", one).get(name) for name in ("id", "owner", "ver", "v", "note")) for one in items]
    names = sorted(values(rows("SELECT content FROM emb LIMIT 1000000"), "content"))
    searches = []
    for n in range(5):
        vector = ", ".join(str(((n * 31 + i * 17) % 100) / 100) for i in range(128))
        found = rows(f"VECTOR SEARCH emb SIMILAR TO [{vector}] MODE EXACT LIMIT 5")
        searches.append(json.dumps([(one.get("values", one).get("content"), one.get("values", one).get("distance")) for one in found]))
    return items, names, searches


def saves(times):
    answers = [post("/checkpoint", {}) for _ in range(times)]
    print("  saves:", [(status, text[:160]) for status, text in answers])
    return all(status == 200 for status, _ in answers)


copies = pathlib.Path("copies")
for name in ("old", "new"):
    shutil.copytree(folder, copies / name)
server = Server(old, copies / "old")
before = state()
print("without the change:", len(before[0]), "rows,", len(before[1]), "vectors,", before[2][0])
assert len(before[0]) > 100 and len(before[1]) > 100 and "null" not in before[2][0].lower()
print("RED AS EXPECTED" if not saves(2) else "the old version saves it: this folder shows nothing")
server.end(signal.SIGKILL)

for turn, how in enumerate([signal.SIGKILL, signal.SIGTERM, signal.SIGTERM]):
    server = Server(new, copies / "new")
    after = state()
    assert after == before, f"start {turn}: other rows or answers"
    assert saves(2), f"start {turn}: no save"
    assert state() == before, f"start {turn}: other rows or answers after the saves"
    for sql in ("CREATE TABLE IF NOT EXISTS mine (id INT, t TEXT)", f"INSERT INTO mine (id, t) VALUES ({turn}, 'a')"):
        status, text = query(sql)
        assert status == 200, (sql, text[:300])
    assert saves(1), f"start {turn}: no save after a change"
    assert len(rows("SELECT id FROM mine")) == turn + 1
    print(f"with the change, start {turn}: the same rows and answers")
    server.end(how)
for line in open(copies / "new.log"):
    if "is written again" in line or "ERROR" in line:
        print("  log:", line.strip()[:300])
print("PASSED")
