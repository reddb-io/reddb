"""Restart on the same disk after a kill, with a lease and the log archive (B-604).
usage: python same_disk_check.py <official v1.62.26> <new version>
Loopback only, made-up data, temporary folders."""
import http.client, json, os, shutil, subprocess, sys, tempfile, time

SERVERS = [os.path.abspath(p) for p in sys.argv[1:]]
failed = []
running = []


def check(name, found, wanted):
    good = found == wanted
    print("  %s %s: %s%s" % ("ok  " if good else "FAIL", name, found, "" if good else ", expected %s" % (wanted,)), flush=True)
    if not good:
        failed.append(name)


def call(port, path, body="{}"):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    c.request("POST", path, body, {"Content-Type": "application/json"})
    r = c.getresponse()
    return r.status, r.read().decode(errors="replace")


def query(port, sql):
    status, body = call(port, "/query", json.dumps({"query": sql}))
    assert status == 200, (sql, status, body[:300])
    return json.loads(body)["result"]["records"]


def ids(port):
    return sorted(r["values"]["id"] for r in query(port, "SELECT id FROM orders"))


def insert(port, *numbers):
    for n in numbers:
        query(port, "INSERT INTO orders (id, note) VALUES (%d, 'server %d order %d')" % (n, port, n))


def backup(port):
    status, body = call(port, "/admin/backup")
    assert status == 200 and '"uploaded":true' in body.replace(" ", ""), (status, body[:400])


def start(exe, folder, data, port, *more, store=None, preset="embedded", **env):
    """Starts a server and returns it, or its last log lines if it stops."""
    clean = {k: v for k, v in os.environ.items() if not k.upper().startswith("RED")}
    if store:
        clean.update(RED_BACKEND="fs", RED_FS_PATH=store, RED_AUTO_RESTORE="true")
    clean.update(env)
    log_path = os.path.join(folder, "log-%d.txt" % port)
    with open(log_path, "ab") as log:
        begin = log.tell()
        p = subprocess.Popen([exe, "server", "--path", os.path.join(folder, data, "data.rdb"), *(("--storage-preset", preset) if preset else ()),
                              "--http-bind", "127.0.0.1:%d" % port, "--grpc-bind", "127.0.0.1:%d" % (port + 1),
                              "--wire-bind", "127.0.0.1:%d" % (port + 2), *more], stdout=log, stderr=log, env=clean, cwd=folder)
    running.append(p)
    for _ in range(300):
        if p.poll() is not None:
            break
        try:
            if call(port, "/query", json.dumps({"query": "SELECT 1 AS x"}))[0] == 200:
                return p
        except OSError:
            pass
        time.sleep(0.2)
    kill(p)
    return open(log_path, encoding="utf-8", errors="replace").read()[begin:][-1500:]


def kill(p):
    if not isinstance(p, str):
        p.kill()
        p.wait()


def stop(port, p):
    p.terminate()
    try:
        p.wait(30)
    except subprocess.TimeoutExpired:
        print("  the server didn't stop in 30 s, killed")
        kill(p)


def now():
    time.sleep(0.05)
    t = int(time.time() * 1000)
    time.sleep(0.05)
    return t


def files(folder):
    return sorted(os.path.relpath(os.path.join(root, f), folder).replace(os.sep, "/") for root, _, names in os.walk(folder) for f in names)


def log_parts(folder):
    return [f for f in files(folder) if f.endswith(".wal") and ("/x/" + f).split("/")[-2] in ("wal", "x")]


def log_of(d):
    text = open(os.path.join(d, "log-18940.txt"), encoding="utf-8", errors="replace").read()
    return [l[:400] for l in text.splitlines() if any(w in l.lower() for w in ("started with", "restored", "temporary", "generation", "newer"))]


def stores(folder):
    """Every place that still has a data file."""
    return sorted(os.path.join(root, f) for root, _, names in os.walk(folder) for f in names if f.endswith((".rdb", ".wal", "-wal")) or f == "data")


def read_copy(exe, d, preset, source, name):
    """Copies a folder and reads it with a server that has no lease and no store."""
    target = os.path.join(d, name)
    shutil.copytree(source, target)
    p = start(exe, d, name, 18990, preset=preset)
    found = "does not start: " + p[-300:] if isinstance(p, str) else ids(18990)
    kill(p)
    return found


OLD, NEW = SERVERS
ALL = {"RED_LEASE_REQUIRED": "true", "RED_LEASE_TTL_SECS": "5", "RED_SERVERLESS_WAL_ARCHIVE": "true"}


class Disk:
    def __init__(self, name, preset="serverless"):
        self.name, self.preset = name, preset
        self.d = tempfile.mkdtemp(prefix="same-disk-")
        os.mkdir(os.path.join(self.d, "tmp"))
        print("==", name, flush=True)

    def run(self, exe, wanted, *new, end="kill", data="data", create=False, step=""):
        """Starts, compares the rows, inserts new ones and ends at once."""
        env = dict(ALL, TMPDIR=os.path.join(self.d, "tmp"))
        p = start(exe, self.d, data, 18940, store=os.path.join(self.d, "store"), preset=self.preset, **env)
        assert not isinstance(p, str), p
        if create:
            query(18940, "CREATE TABLE orders (id INTEGER, note TEXT)")
        else:
            check("%s | %s" % (self.name, step or "start on " + data), ids(18940), wanted)
        insert(18940, *new)
        if end == "stop":
            stop(18940, p)
        else:
            kill(p)
            time.sleep(6)
        for line in log_of(self.d)[-1:]:
            print("     log:", line)

    def set_aside(self, data="data"):
        return [f for f in os.listdir(os.path.join(self.d, data)) if ".set-aside-" in f]

    def log(self):
        return open(os.path.join(self.d, "log-18940.txt"), encoding="utf-8", errors="replace").read()


def new_only(preset):
    s = Disk("new version, preset %s" % preset, preset)
    s.run(NEW, None, 1, 2, create=True)
    s.run(NEW, [1, 2], 3, step="first crash")
    s.run(NEW, [1, 2, 3], 4, step="second crash")
    s.run(NEW, [1, 2, 3, 4], 5, end="stop", step="third crash")
    uploads = [f for f in files(s.d) if f.endswith("/MANIFEST.json")]
    s.run(NEW, [1, 2, 3, 4, 5], 6, end="stop", step="clean stop")
    check("no upload of everything after a clean stop", [f for f in files(s.d) if f.endswith("/MANIFEST.json")], uploads)
    check("nothing set aside", s.set_aside(), [])
    check("nothing in the temporary folder", [f for f in os.listdir(os.path.join(s.d, "tmp")) if "ephemeral" in f], [])
    s.run(NEW, [1, 2, 3, 4, 5, 6], 7, end="stop", data="other", step="empty disk after a clean stop")
    s.run(NEW, [1, 2, 3, 4, 5, 6, 7], end="stop", step="first disk again")
    check("nothing set aside after clean stops", s.set_aside(), [])
    s.run(OLD, [1, 2, 3, 4, 5, 6, 7], 8, end="stop", step="back to v1.62.26 after a clean stop")
    s.run(NEW, [1, 2, 3, 4, 5, 6, 7, 8], step="new version again")


def upgrade(crashes):
    s2 = Disk("v1.62.26 crashed %d times, then the new version" % crashes)
    s2.run(OLD, None, 1, 2, create=True)
    if crashes == 2:
        env = dict(ALL, TMPDIR=os.path.join(s2.d, "tmp"))
        p = start(OLD, s2.d, "data", 18940, store=os.path.join(s2.d, "store"), preset="serverless", **env)
        assert not isinstance(p, str), p
        try:
            print("     v1.62.26 shows", ids(18940))
        except AssertionError:
            print("     v1.62.26 has no table")
            query(18940, "CREATE TABLE orders (id INTEGER, note TEXT)")
        insert(18940, 3)
        kill(p)
        time.sleep(6)
    if crashes == 1:
        s2.run(NEW, [1, 2], 9, step="first start of the new version")
        s2.run(NEW, [1, 2, 9], step="after a crash of the new version")
        check("nothing set aside", s2.set_aside(), [])
        return
    env = dict(ALL, TMPDIR=os.path.join(s2.d, "tmp"))
    p = start(NEW, s2.d, "data", 18940, store=os.path.join(s2.d, "store"), preset="serverless", **env)
    assert not isinstance(p, str), p
    kill(p)
    aside = s2.set_aside()
    check("one folder set aside", len(aside), 1)
    line = [l for l in s2.log().splitlines() if "started with the remote copy" in l][-1]
    print("     log:", line)
    check("the log names it", aside[0] in line, True)
    left = [f for f in os.listdir(os.path.join(s2.d, "tmp")) if "ephemeral" in f and os.path.exists(os.path.join(s2.d, "tmp", f, "data.rdb"))]
    check("the log names the temporary folder", bool(left) and all(f in line for f in left), True)
    check("rows of the first crash", read_copy(NEW, s2.d, "serverless", os.path.join(s2.d, "data", aside[0]), "aside"), [1, 2])
    found = [read_copy(NEW, s2.d, "serverless", os.path.join(s2.d, "tmp", f), "left-%d" % n) for n, f in enumerate(left)]
    check("row of the second crash", any(3 in rows for rows in found), True)


for case in (lambda: new_only("serverless"), lambda: upgrade(1), lambda: upgrade(2)):
    try:
        case()
    except Exception as e:
        print("  FAIL stopped:", repr(e)[:900], flush=True)
        failed.append("stopped")
    for p in running:
        kill(p)
    running.clear()
print("FAILED: %s" % failed if failed else "ALL PASSED")
sys.exit(bool(failed))
