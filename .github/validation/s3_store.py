"""Backups in a real S3 interface: v1.62.26 and the new version (B-370, B-802, B-812, B-816).
usage: python s3_store.py <old red with S3> <new red with S3> <MinIO container>
Loopback only, made-up data, temporary folders."""
import http.client, json, os, shutil, subprocess, sys, tempfile, time

OLD, NEW = map(os.path.abspath, sys.argv[1:3])
MINIO = sys.argv[3]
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
        clean.update(RED_BACKEND="s3", RED_S3_ENDPOINT="http://127.0.0.1:9000", RED_S3_BUCKET="reddb", RED_S3_ACCESS_KEY="testkey",
                     RED_S3_SECRET_KEY="testsecret", RED_REMOTE_KEY=store + "/data.rdb", RED_AUTO_RESTORE="true")
    clean.update(env)
    log_path = os.path.join(folder, "log-%d.txt" % port)
    with open(log_path, "ab") as log:
        begin = log.tell()
        p = subprocess.Popen([exe, "server", "--path", os.path.join(folder, data, "data.rdb"), "--storage-preset", preset,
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


def objects(prefix=""):
    """Names of the stored objects. MinIO keeps each one as a folder with xl.meta."""
    out = subprocess.run(["docker", "exec", MINIO, "find", "/data/reddb", "-name", "xl.meta"], capture_output=True, text=True, check=True).stdout
    names = [line[len("/data/reddb/"):-len("/xl.meta")] for line in out.split()]
    return sorted(n for n in names if n.startswith(prefix))


def content(name):
    return subprocess.run(["docker", "exec", MINIO, "sh", "-c", "cat '/data/reddb/%s/xl.meta' | md5sum" % name], capture_output=True, text=True, check=True).stdout


def remove(name):
    subprocess.run(["docker", "exec", MINIO, "rm", "-r", "/data/reddb/" + name], check=True)


def rows(p, port):
    found = p if isinstance(p, str) else ids(port)
    kill(p)
    return found


PRIMARY = ("--role", "primary")


def two_primaries(exe, label):
    print("== two primaries, one bucket,", label, flush=True)
    d = tempfile.mkdtemp()
    seen, times = {}, {}
    for port, name in ((18900, "two-" + label + "/a"), (18910, "two-" + label + "/b")):
        p = start(exe, d, "data-%d" % port, port, *PRIMARY, store=name)
        assert not isinstance(p, str), p
        query(port, "CREATE TABLE orders (id INTEGER, note TEXT)")
        insert(port, 1)
        backup(port)
        insert(port, 2)
        times[port] = name, now()
        insert(port, 3)
        backup(port)
        kill(p)
        parts = {n: content(n) for n in objects() if n.endswith(".wal") and (n.startswith("wal/") or n.startswith("two-" + label))}
        seen[port] = parts
    replaced = [n for n, c in seen[18900].items() if seen[18910].get(n) != c]
    for port, (name, time_between) in times.items():
        p = start(NEW, d, "time-%d" % port, port, *PRIMARY, store=name, RED_RESTORE_TO_TIMESTAMP=str(time_between))
        times[port] = rows(p, port)
    shutil.rmtree(d, ignore_errors=True)
    return seen, replaced, list(times.values())


def old_two():
    seen, replaced, found = two_primaries(OLD, "old")
    check("v1.62.26: the log is at the top of the bucket", all(n.startswith("wal/") for n in seen[18910]) and len(seen[18910]) > 0, True)
    check("v1.62.26: the second primary replaces parts of the first", len(replaced) > 0, True)
    check("a time between two old backups is refused", [isinstance(f, str) and "would not be complete" in f for f in found], [True, True])


def new_two():
    seen, replaced, found = two_primaries(NEW, "new")
    mine = {n for n in seen[18910] if n.startswith("two-new/")}
    check("new version: the log is next to the backups", len(mine), 4)
    check("new version: nothing is replaced", [n for n in replaced if n in mine], [])
    check("a time between two backups", found, [[1, 2], [1, 2]])


def upgrade(lease):
    env = {"RED_LEASE_REQUIRED": "true", "RED_LEASE_TTL_SECS": "5"} if lease else {}
    store, port = "upgrade-%s" % ("lease" if lease else "plain"), 18920
    print("== upgrade,", store, flush=True)
    d = tempfile.mkdtemp()
    again = lambda exe, data, **more: start(exe, d, data, port, *PRIMARY, store=store, **env, **more)
    pause = lambda: time.sleep(7 if lease else 0)
    p = again(OLD, "data")
    assert not isinstance(p, str), p
    query(port, "CREATE TABLE orders (id INTEGER, note TEXT)")
    insert(port, 1, 2)
    backup(port)
    insert(port, 3)
    backup(port)
    kill(p)
    pause()
    check("new version, empty disk", rows(again(NEW, "empty-1"), port), [1, 2, 3])
    pause()
    p = again(NEW, "data")
    assert not isinstance(p, str), p
    check("new version on the old disk", ids(port), [1, 2, 3])
    insert(port, 4)
    backup(port)
    insert(port, 5)
    between = now()
    insert(port, 6)
    backup(port)
    kill(p)
    pause()
    check("log next to the backups", len([n for n in objects(store + "/wal/") if n.endswith(".wal")]), 2)
    check("new version, empty disk, after the upgrade", rows(again(NEW, "empty-2"), port), [1, 2, 3, 4, 5, 6])
    pause()
    if not lease:
        check("a time between two new backups", rows(again(NEW, "time", RED_RESTORE_TO_TIMESTAMP=str(between)), port), [1, 2, 3, 4, 5])
    shutil.rmtree(d, ignore_errors=True)


def newest_state(role):
    store, port = "newest-" + (role or "single"), 18930
    print("== newest state,", store, flush=True)
    d = tempfile.mkdtemp()
    extra = ("--role", role) if role else ()
    again = lambda data: start(NEW, d, data, port, *extra, store=store, RED_BACKUP_ON_SHUTDOWN="false")
    p = again("data")
    assert not isinstance(p, str), p
    query(port, "CREATE TABLE orders (id INTEGER, note TEXT)")
    insert(port, 1)
    backup(port)
    insert(port, 2)
    stop(port, p)
    check("rows after the last backup", rows(again("empty-1"), port), [1, 2])
    p = again("data")
    insert(port, 3)
    backup(port)
    kill(p)
    newest = max((n for n in objects(store + "/snapshots/") if n.endswith(".snapshot")), key=lambda n: int(n.rsplit("/", 1)[1].split(".")[0].split("-")[-1]))
    for name in objects(store + "/snapshots/"):
        if name.startswith(newest):
            remove(name)
    found = rows(again("empty-2"), port)
    if role:
        check("lost newest backup, but the log has the row", found, [1, 2, 3])
    else:
        check("lost newest backup is refused", isinstance(found, str) and "would not be complete" in found, True)
    shutil.rmtree(d, ignore_errors=True)


for name, action in (("old two", old_two), ("new two", new_two), ("upgrade", lambda: upgrade(False)), ("upgrade with a lease", lambda: upgrade(True)),
                     ("newest, primary", lambda: newest_state("primary")), ("newest, single", lambda: newest_state(None))):
    try:
        action()
    except Exception as e:
        check(name, repr(e)[:900], "no error")
    for p in running:
        kill(p)
    running.clear()
print("objects:", objects())
print("FAILED: %s" % failed if failed else "ALL PASSED")
sys.exit(bool(failed))
