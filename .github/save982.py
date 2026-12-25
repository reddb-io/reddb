"""save982.py RED SHIM: why the first save of a table takes so long (B-982). Made-up data, loopback."""
import collections, json, os, re, shutil, subprocess, sys, threading, time, urllib.request

RED, SHIM = map(os.path.abspath, sys.argv[1:3])
PORT, WORK, COUNTS, OFF = 16100, os.path.abspath("work"), "/dev/shm/save982.json", "/dev/shm/save982.off"
ROWS, BATCH = 1_000_000, 500
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def http(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(),
                                     {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=900) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def server_pid():
    found = subprocess.run(["pgrep", "-xf", f"{RED} server .*"], capture_output=True, text=True).stdout.split()
    if len(found) != 1:
        raise SystemExit(f"server processes: {found}")
    return int(found[0])


def start():
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    for path in (COUNTS, OFF):
        if os.path.exists(path):
            os.remove(path)
    log = open(WORK + "/log", "ab")
    scope = ["sudo", "systemd-run", "--scope", "--quiet", "-p", "MemoryMax=2G", "-p", "MemorySwapMax=0", f"--uid={os.getuid()}",
             f"--setenv=LD_PRELOAD={SHIM}", f"--setenv=SAVE_COUNTS={COUNTS}", f"--setenv=SAVE_NOSYNC={OFF}"]
    process = subprocess.Popen([*scope, "taskset", "-c", "0-1", RED, "server", f"--path={WORK}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    for _ in range(400):
        try:
            http("/health/live")
            return process, server_pid()
        except OSError:
            time.sleep(.1)
    raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-1500:])


def load():
    ask("CREATE TABLE t (id BIGINT PRIMARY KEY, amount BIGINT, name TEXT, note TEXT)")
    left, lock, broken = iter(range(1, ROWS + 1, BATCH)), threading.Lock(), []

    def work():
        while not broken:
            with lock:
                first = next(left, None)
            if first is None:
                return
            rows = ", ".join(f"({i}, {i * 7919 % 100003}, 'name-{i * 31 % 9973}', 'note-{i * 2654435761 % 2**32:032x}')"
                             for i in range(first, first + BATCH))
            try:
                ask(f"INSERT INTO t (id, amount, name, note) VALUES {rows}")
            except BaseException as error:  # noqa: BLE001
                broken.append(error)

    threads = [threading.Thread(target=work) for _ in range(8)]
    began = time.time()
    [t.start() for t in threads]
    [t.join() for t in threads]
    if broken:
        raise SystemExit(f"load: {broken[0]!r}")
    return time.time() - began


def state(pid):
    time.sleep(.15)
    stat = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    io = dict(line.split(": ") for line in open(f"/proc/{pid}/io").read().strip().split("\n"))
    return dict(counts=json.load(open(COUNTS)), user=int(stat[11]) / 100, system=int(stat[12]) / 100,
                disk_mb=int(io["write_bytes"]) / 1e6, read_mb=int(io["read_bytes"]) / 1e6, calls=int(io["syscw"]))


def difference(before, after, wall):
    print(f"   {wall:7.2f} s, CPU {after['user'] - before['user']:.2f} + {after['system'] - before['system']:.2f} s, "
          f"written {after['disk_mb'] - before['disk_mb']:.0f} MB, read {after['read_mb'] - before['read_mb']:.0f} MB, "
          f"write calls {after['calls'] - before['calls']}")
    for name in after["counts"]:
        w, b, wt, s, st = (y - x for x, y in zip(before["counts"][name], after["counts"][name]))
        print(f"      {name:6} {w:7} writes {b / 1e6:8.1f} MB in {wt / 1e9:6.2f} s, {s:6} flushes in {st / 1e9:6.2f} s "
              f"({st / max(s, 1) / 1e6:.2f} ms each)")
    sys.stdout.flush()


def step(pid, title, quiet_sync, trace):
    print(f"\n-- {title}", flush=True)
    if quiet_sync:
        open(OFF, "w").close()
    recorders = []
    if trace:
        recorders = [subprocess.Popen(["sudo", "perf", "record", "-q", "-p", str(pid), "-o", f"{WORK}/{name}.data", *what],
                                      stderr=subprocess.DEVNULL)
                     for name, what in (("sync", ["-e", "syscalls:sys_enter_fsync", "-e", "syscalls:sys_enter_fdatasync", "-c", "1",
                                                  "--call-graph", "fp", "-m", "8M"]),
                                        ("cpu", ["-e", "cpu-clock", "-F", "99", "--call-graph", "fp"]))]
        time.sleep(2)
    at, before, began = os.path.getsize(WORK + "/log"), state(pid), time.time()
    http("/checkpoint", {})
    wall = time.time() - began
    difference(before, state(pid), wall)
    for recorder in recorders:
        subprocess.run(["sudo", "pkill", "-INT", "-P", str(recorder.pid)])
    for recorder in recorders:
        recorder.wait()
    if quiet_sync:
        os.remove(OFF)
    with open(WORK + "/log", errors="replace") as log:
        log.seek(at)
        for line in log.read().split("\n"):
            if re.search("checkpoint|copied|publication", line):
                print("     ", re.sub(r"\x1b\[[0-9;]*m", "", line)[:420])
    if trace:
        stacks(began)
    sys.stdout.flush()


def short(name):
    name = re.sub(r"\+0x[0-9a-f]+$", "", name)
    name = re.sub(r"::h[0-9a-f]{16}$", "", name)
    name = re.sub(r"<([^<>]|<[^<>]*>)*>", "<>", name)
    return "::".join(name.split("::")[-2:])


def stacks(began):
    for name, top in (("sync", 40), ("cpu", 6)):
        text = subprocess.run(["sudo", "perf", "script", "--no-inline", "-F", "event,ip,sym", "-i", f"{WORK}/{name}.data"],
                              capture_output=True, text=True, errors="replace").stdout
        paths, leaves, total = collections.Counter(), collections.Counter(), 0
        parts, slots = collections.Counter(), collections.Counter()
        print("   first sample: " + text[:900].replace("\n", " / "))
        for block in text.split("\n\n"):
            frames = [short(line.strip().split(" ", 1)[1]) for line in block.split("\n") if re.match(r"\s+[0-9a-f]+ \S", line)]
            ours = [f for f in frames if "::" in f and not re.search(r"^(io|fs|sys|core|std|alloc|function|unix|ops)::|call_once|File::", f)]
            if not frames:
                continue
            total += 1
            whole = " ".join(frames)
            part = next((p for p in ("StagedIndexCollector", "stage_candidate_off_lock", "catch_up", "prepare_paced_primary", "Manifest::build",
                                     "project_sql_tables", "persist_checkpoint_scoped", "checkpoint_local_metadata_cut", "reclaim_mvcc") if p in whole), "other")
            parts[part] += 1
            paths[part + ": " + " < ".join(ours[:9])] += 1
            leaves[frames[0]] += 1
        print(f"   {name}: {total} samples" + (""))
        print("   by part: " + ", ".join(f"{p} {c}" for p, c in parts.most_common()))
        for path, count in paths.most_common(top):
            print(f"      {100 * count / max(total, 1):5.1f}% {path[:900]}")
        if name == "cpu":
            print("   cpu, last function: " + ", ".join(f"{f} {100 * c / max(total, 1):.1f}%" for f, c in leaves.most_common(20)))


for title, quiet_sync, trace in (("as it is, traced", False, True), ("as it is", False, False)):
    process, pid = start()
    before = state(pid)
    seconds = load()
    print(f"\n==== {title}: loaded {ROWS} rows in {seconds:.1f} s = {ROWS / seconds:.0f} rows/s", flush=True)
    difference(before, state(pid), seconds)
    step(pid, "first save", quiet_sync, trace)
    print(f"   file: {os.path.getsize(WORK + '/a.rdb') / 1e6:.0f} MB")
    step(pid, "second save, nothing changed", quiet_sync, False)
    if int(next(iter(ask("SELECT COUNT(*) FROM t")[0].values()))) != ROWS:
        raise SystemExit("WRONG number of rows")
    subprocess.run(["kill", "-9", str(pid)])
    process.wait()
print("END", flush=True)
