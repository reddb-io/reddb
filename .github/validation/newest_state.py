"""Which rows an empty disk gets back after an older online backup (B-816).
usage: python newest_state.py <red> [<red> ...]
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


def newest_state(exe, label, preset, role, end, **env):
    """Row 1, online backup, row 2, then `end`. What does an empty disk get?"""
    d = tempfile.mkdtemp(prefix="newest-state-")
    store = os.path.join(d, "store")
    extra = ("--role", "primary") if role == "primary" else ()
    try:
        p = start(exe, d, "data", 18940, *extra, store=store, preset=preset, **env)
        if isinstance(p, str):
            found = "does not start: " + p[-300:]
        else:
            query(18940, "CREATE TABLE orders (id INTEGER, note TEXT)")
            insert(18940, 1)
            backup(18940)
            insert(18940, 2)
            if "checkpoint" in end:
                status, body = call(18940, "/checkpoint")
                assert status == 200, (status, body[:300])
            if "wait" in end:
                time.sleep(75)
            if "stop" in end:
                stop(18940, p)
            else:
                kill(p)
            p = start(exe, d, "empty", 18940, *extra, store=store, preset=preset, **env)
            found = "does not start: " + p[-400:] if isinstance(p, str) else ids(18940)
            kill(p)
    except Exception as e:
        found = repr(e)[:400]
    print("SHOW %s | %s | %s | %s | %s | rows: %s" % (label, preset, role or "single", end, env or "default", found), flush=True)
    for p in running:
        kill(p)
    running.clear()
    shutil.rmtree(d, ignore_errors=True)


for exe in SERVERS:
    label = subprocess.run([exe, "--version"], capture_output=True, text=True).stdout.strip()
    for preset in ("embedded",):
        for role in ("primary", None):
            newest_state(exe, label, preset, role, "stop")
            newest_state(exe, label, preset, role, "stop", RED_BACKUP_ON_SHUTDOWN="false")
            newest_state(exe, label, preset, role, "kill")
            newest_state(exe, label, preset, role, "checkpoint, kill")
        newest_state(exe, label, preset, "primary", "stop", RED_BACKUP_ON_SHUTDOWN="false", RED_AUTO_RESTORE="false")
    newest_state(exe, label, "embedded", "primary", "wait 75 s, kill")
