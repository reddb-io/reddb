"""Backups written by v1.62.26, read by a new version (B-812, B-802).
usage: python old_backup.py <old red> <new red>
Loopback only, made-up data, temporary folders."""
import http.client, json, os, shutil, subprocess, sys, tempfile, time

OLD, NEW = map(os.path.abspath, sys.argv[1:3])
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


def start(exe, folder, data, port, *more, store=None, **env):
    """Starts a server and returns it, or its last log lines if it stops."""
    clean = {k: v for k, v in os.environ.items() if not k.upper().startswith("RED")}
    if store:
        clean.update(RED_BACKEND="fs", RED_FS_PATH=store, RED_AUTO_RESTORE="true")
    clean.update(env)
    log_path = os.path.join(folder, "log-%d.txt" % port)
    with open(log_path, "ab") as log:
        begin = log.tell()
        p = subprocess.Popen([exe, "server", "--path", os.path.join(folder, data, "data.rdb"), "--storage-preset", "embedded",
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


def restore(exe, folder, store, name, target, wal=None):
    """red pitr-restore, then the rows, or the error."""
    out = os.path.join(folder, name)
    root = os.path.join(store, "clusters", "dev")
    r = subprocess.run([exe, "pitr-restore", "--snapshot-prefix", os.path.join(root, "snapshots"), "--wal-prefix", wal or os.path.join(root, "wal"),
                        "--target-time", str(target), "--dest", os.path.join(out, "data.rdb")], capture_output=True, text=True, cwd=folder)
    if r.returncode:
        return (r.stdout + r.stderr)[-700:]
    p = start(exe, folder, name, 18990)
    if isinstance(p, str):
        return "does not start: " + p
    found = ids(18990)
    kill(p)
    return found


def new_folder():
    return tempfile.mkdtemp(prefix="old-backup-")


def two_primaries(exe, label):
    """The same start folder stands for the same bucket: `wal/` is relative to it."""
    print("== two primaries with their own stores, one bucket,", label)
    d = new_folder()
    servers = []
    times = {}
    for port, store in ((18900, "a"), (18910, "b")):
        p = start(exe, d, "data-" + store, port, "--role", "primary", store=os.path.join(d, "store", store))
        assert not isinstance(p, str), p
        servers.append(p)
        query(port, "CREATE TABLE orders (id INTEGER, note TEXT)")
    first = None
    for port, store in ((18900, "a"), (18910, "b")):
        insert(port, 1)
        backup(port)
        insert(port, 2)
        times[store] = now()
        insert(port, 3)
        backup(port)
        if store == "a":
            first = {f: open(os.path.join(d, f), "rb").read() for f in log_parts(d)}
            print("  log of the first:", list(first))
    after = {f: open(os.path.join(d, f), "rb").read() for f in log_parts(d)}
    replaced = [f for f in first if after.get(f) != first[f]]
    print("  log of both:", list(after))
    for p in servers:
        kill(p)
    result = len(first), len(after), len(replaced)
    restored = {s: restore(NEW, d, os.path.join(d, "store", s), "restored-" + s, times[s]) for s in ("a", "b")}
    shutil.rmtree(d, ignore_errors=True)
    return result, restored


def upgrade(lease):
    env = {"RED_LEASE_REQUIRED": "true", "RED_LEASE_TTL_SECS": "5"} if lease else {}
    print("== backups by v1.62.26, then the new version,", "with a lease" if lease else "without a lease")
    d = new_folder()
    store = os.path.join(d, "store", "a")
    port = 18920
    again = lambda exe, data: start(exe, d, data, port, "--role", "primary", store=store, **env)
    old = again(OLD, "data")
    if isinstance(old, str):
        print("  v1.62.26 doesn't start this way:", old[-600:])
        failed.append("start of v1.62.26")
        return
    query(port, "CREATE TABLE orders (id INTEGER, note TEXT)")
    insert(port, 1, 2)
    backup(port)
    insert(port, 3)
    old_time = now()
    insert(port, 4)
    backup(port)
    print("  log parts:", log_parts(d))
    check("log parts away from the backups", [f for f in log_parts(d) if f.startswith("wal/")] != [], True)
    kill(old)
    time.sleep(7 if lease else 0)
    shutil.copytree(store, os.path.join(d, "store-old"))

    # The case of the Coordinator: the newest state on an empty disk.
    p = again(NEW, "empty-1")
    check("new version, empty disk", p if isinstance(p, str) else ids(port), [1, 2, 3, 4])
    kill(p)
    time.sleep(7 if lease else 0)
    shutil.rmtree(store)
    shutil.copytree(os.path.join(d, "store-old"), store)

    # A time between two old backups.
    found = restore(NEW, d, store, "r1", old_time)
    check("time between two old backups is refused", isinstance(found, str) and "would not be complete" in found and "has its log in `wal/`" in found, True)
    if isinstance(found, str):
        print("   ", found.strip()[-420:])
    check("the same with --wal-prefix", restore(NEW, d, store, "r2", old_time, wal=os.path.join(d, "wal")), [1, 2, 3])
    print("  v1.62.26 gives for this time:", str(restore(OLD, d, store, "r3", old_time)).strip()[-300:])

    # The newest old backup is lost.
    lost = os.path.join(d, "store-lost")
    shutil.copytree(store, lost)
    snapshots = os.path.join(lost, "clusters", "dev", "snapshots")
    newest = max((f for f in os.listdir(snapshots) if f.endswith(".snapshot")), key=lambda f: os.path.getmtime(os.path.join(snapshots, f)))
    for f in os.listdir(snapshots):
        if f.startswith(newest):
            os.remove(os.path.join(snapshots, f))
    found = restore(NEW, d, lost, "r4", 0)
    check("lost newest backup is refused", isinstance(found, str) and "would not be complete" in found, True)
    check("lost newest backup with --wal-prefix", restore(NEW, d, lost, "r5", 0, wal=os.path.join(d, "wal")), [1, 2, 3, 4])

    # The old disk goes on with the new version.
    p = again(NEW, "data")
    if isinstance(p, str):
        check("new version on the old disk", p, "starts")
        return
    check("new version on the old disk", ids(port), [1, 2, 3, 4])
    before = log_parts(os.path.join(d, "wal"))
    insert(port, 5)
    backup(port)
    insert(port, 6)
    new_time = now()
    insert(port, 7)
    backup(port)
    check("nothing more in the old place", log_parts(os.path.join(d, "wal")), before)
    check("log next to the backups", len(log_parts(os.path.join(store, "clusters", "dev", "wal"))), 2)
    kill(p)
    time.sleep(7 if lease else 0)
    check("time between two new backups", restore(NEW, d, store, "r6", new_time), [1, 2, 3, 4, 5, 6])
    found = restore(NEW, d, store, "r7", old_time)
    check("time between two old backups, after the upgrade", isinstance(found, str), True)
    p = again(NEW, "empty-2")
    check("new version, empty disk, after the upgrade", p if isinstance(p, str) else ids(port), [1, 2, 3, 4, 5, 6, 7])
    kill(p)
    shutil.rmtree(d, ignore_errors=True)


def after_the_last_backup(exe, label, lease):
    """Only shown: rows written after the last backup, and a normal stop."""
    env = {"RED_BACKUP_ON_SHUTDOWN": "false"}
    if lease:
        env.update(RED_LEASE_REQUIRED="true", RED_LEASE_TTL_SECS="5")
    d = new_folder()
    store = os.path.join(d, "store", "a")
    for with_backup in (False, True):
        name = "yes" if with_backup else "no"
        p = start(exe, d, "data-" + name, 18940, "--role", "primary", store=store + name, **env)
        if isinstance(p, str):
            print("  does not start:", p[-300:])
            continue
        query(18940, "CREATE TABLE orders (id INTEGER, note TEXT)")
        insert(18940, 1)
        if with_backup:
            backup(18940)
        insert(18940, 2)
        stop(18940, p)
        time.sleep(7 if lease else 0)
        p = start(exe, d, "empty-" + name, 18940, "--role", "primary", store=store + name, **env)
        try:
            found = p[-300:] if isinstance(p, str) else ids(18940)
        except AssertionError as e:
            found = str(e)[:200]
        print("SHOW %s, lease %s, a backup before row 2: %s, rows after an empty disk: %s" % (label, lease, name, found), flush=True)
        kill(p)
    shutil.rmtree(d, ignore_errors=True)


def run(name, action):
    try:
        return action()
    except Exception as e:
        print("  FAIL", name, repr(e)[:700], flush=True)
        failed.append(name)
    finally:
        for p in running:
            kill(p)
        running.clear()


def old_two():
    (first, both, replaced), restored = two_primaries(OLD, "v1.62.26")
    check("the second primary replaces log parts of the first", replaced > 0, True)
    print("  parts of the first %d, of both %d, replaced %d" % (first, both, replaced))
    for s, found in restored.items():
        check("a time between two old backups is refused, " + s, isinstance(found, str), True)


def new_two():
    (first, both, replaced), restored = two_primaries(NEW, "new version")
    check("no log part is replaced", (replaced, both), (0, 2 * first))
    for s, found in restored.items():
        check("a time between two backups, " + s, found, [1, 2])


run("two primaries, old", old_two)
run("two primaries, new", new_two)
run("upgrade", lambda: upgrade(False))
run("upgrade with a lease", lambda: upgrade(True))
for exe, label in ((OLD, "v1.62.26"), (NEW, "new")):
    for lease in (False, True):
        run("rows after the last backup", lambda: after_the_last_backup(exe, label, lease))
print("FAILED:" if failed else "ALL PASSED", failed or "")
sys.exit(bool(failed))
