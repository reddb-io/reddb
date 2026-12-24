"""Restart on the same disk after a kill, with a lease and the log archive (B-604).
usage: python same_disk.py <red> [<red> ...]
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
    call(port, "/admin/shutdown")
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


def two_kills(exe, preset, archive, wait):
    d = tempfile.mkdtemp(prefix="same-disk-")
    tmp = os.path.join(d, "tmp")
    os.mkdir(tmp)
    env = {"RED_LEASE_REQUIRED": "true", "RED_LEASE_TTL_SECS": "5", "TMPDIR": tmp}
    if archive:
        env["RED_SERVERLESS_WAL_ARCHIVE"] = "true"
    name = "preset %s, archive %s, kill after %s s" % (preset or "none", archive, wait)
    again = lambda: start(exe, d, "data", 18940, store=os.path.join(d, "store"), preset=preset, **env)
    p = again()
    assert not isinstance(p, str), p
    query(18940, "CREATE TABLE orders (id INTEGER, note TEXT)")
    insert(18940, 1)
    assert call(18940, "/checkpoint")[0] == 200
    insert(18940, 2)
    time.sleep(wait)
    kill(p)
    time.sleep(6)
    before = read_copy(exe, d, preset, os.path.join(d, "data"), "copy-1")
    p = again()
    first = p[-300:] if isinstance(p, str) else ids(18940)
    print("SHOW %s | first kill: data folder has %s, the restarted server shows %s" % (name, before, first), flush=True)
    print("     files in the temporary folder:", [os.path.relpath(f, tmp) for f in stores(tmp)][:8])
    for line in log_of(d)[-4:]:
        print("     log:", line)
    insert(18940, 3)
    time.sleep(wait)
    kill(p)
    time.sleep(6)
    folder = read_copy(exe, d, preset, os.path.join(d, "data"), "copy-2")
    left = {}
    for n, f in enumerate(f for f in stores(tmp) if f.endswith(".rdb")):
        try:
            source = os.path.dirname(f)
            target = os.path.join(d, "left-%d" % n)
            shutil.copytree(source, target)
            if os.path.basename(f) != "data.rdb":
                left[os.path.relpath(f, tmp)] = "other name, not opened"
                continue
            q = start(exe, d, "left-%d" % n, 18990, preset=preset)
            left[os.path.relpath(f, tmp)] = q[-200:] if isinstance(q, str) else ids(18990)
            kill(q)
        except Exception as e:
            left[os.path.relpath(f, tmp)] = repr(e)[:200]
    p = again()
    second = p[-300:] if isinstance(p, str) else ids(18940)
    print("SHOW %s | second kill after row 3: data folder has %s, left in the temporary folder %s, the restarted server shows %s" % (name, folder, left, second), flush=True)
    kill(p)
    shutil.rmtree(d, ignore_errors=True)


for exe in SERVERS:
    print(subprocess.run([exe, "--version"], capture_output=True, text=True).stdout.strip())
    for preset, archive, wait in (("serverless", True, 1), ("serverless", True, 1), ("serverless", True, 8), ("serverless", False, 1), ("embedded", True, 1)):
        try:
            two_kills(exe, preset, archive, wait)
        except Exception as e:
            print("SHOW", preset, archive, wait, "stopped:", repr(e)[:600], flush=True)
        for p in running:
            kill(p)
        running.clear()
