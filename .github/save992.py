"""save992.py MAIN ORDERED SHIM: what a checkpoint writes while a table grows (B-992). Made-up data, loopback."""
import json, os, re, shutil, subprocess, sys, threading, time, urllib.error, urllib.request

MAIN, ORDERED, SHIM = map(os.path.abspath, sys.argv[1:4])
RED = MAIN
PORT, WORK, COUNTS, OFF = 16100, os.path.abspath("work"), "/dev/shm/save982.json", "/dev/shm/save982.off"
ROWS, BATCH, MARK = 3_000_000, 500, 500_000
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


def start(fresh=True):
    if fresh:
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


def state(pid):
    stat = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    io = dict(line.split(": ") for line in open(f"/proc/{pid}/io").read().strip().split("\n"))
    return dict(counts=json.load(open(COUNTS)), user=int(stat[11]) / 100, system=int(stat[12]) / 100,
                disk_mb=int(io["write_bytes"]) / 1e6, read_mb=int(io["read_bytes"]) / 1e6, calls=int(io["syscw"]))


NUMBERS = ("elapsed_ms", "lock_hold_ms_last", "sparse_data_ms_last", "sparse_postings_ms_last", "publication_ms_last", "wal_truncation_ms_last")


def batches(way):
    """The first keys that each client sends."""
    first = range(1, ROWS + 1, BATCH)
    if way == "strict order, 1 client":
        return [iter(first)]
    if way == "8 far ranges":
        part = len(first) // 8
        return [iter(first[k * part:(k + 1) * part]) for k in range(8)]
    left, lock = iter(first), threading.Lock()

    def shared():
        while True:
            with lock:
                found = next(left, None)
            if found is None:
                return
            yield found
    return [shared() for _ in range(8)]


def load(pid, way, primary_key):
    ask(f"CREATE TABLE t (id BIGINT {'PRIMARY KEY' if primary_key else 'NOT NULL'}, grp BIGINT, amount BIGINT, note TEXT)")
    done, lock, broken, slowest = [0], threading.Lock(), [], [0.0]

    def work(mine):
        try:
            for first in mine:
                rows = ", ".join(f"({i}, {i % 100}, {i * 7919 % 1000003}, '{i * 2654435761 % 2**32:032x}')" for i in range(first, first + BATCH))
                began = time.time()
                ask(f"INSERT INTO t (id, grp, amount, note) VALUES {rows}")
                with lock:
                    done[0] += BATCH
                    slowest[0] = max(slowest[0], time.time() - began)
        except BaseException as error:  # noqa: BLE001
            broken.append(error)

    threads = [threading.Thread(target=work, args=(mine,), daemon=True) for mine in batches(way)]
    marks, began = [(0, time.time(), state(pid), os.path.getsize(WORK + "/log"))], time.time()
    [t.start() for t in threads]
    while any(t.is_alive() for t in threads):
        if broken:
            raise SystemExit(f"load: {broken[0]!r}")
        if done[0] >= marks[-1][0] + MARK:
            marks.append((done[0], time.time(), state(pid), os.path.getsize(WORK + "/log")))
        time.sleep(.05)
    if done[0] != ROWS:
        raise SystemExit(f"load: {done[0]} rows, {broken}")
    if ROWS - marks[-1][0] > MARK / 2:
        marks.append((ROWS, time.time(), state(pid), os.path.getsize(WORK + "/log")))
    return time.time() - began, slowest[0], marks


def table(marks):
    names = list(marks[0][2]["counts"]["pages"])
    print("        rows  rows/s ckpts new rows | MB for each checkpoint: data, log, kernel | pages of 16 KB for each checkpoint | ms of each checkpoint")
    for (r0, t0, a, l0), (r1, t1, b, l1) in zip(marks, marks[1:]):
        with open(WORK + "/log", "rb") as log:
            log.seek(l0)
            text = re.sub(r"\x1b\[[0-9;]*m", "", log.read(l1 - l0).decode(errors="replace"))
        lines = [line for line in text.split("\n") if "volume delta checkpoint completed" in line]
        n = max(len(lines), 1)
        took = {k: sum(int(m) for line in lines for m in re.findall(rf"\b{k}=(\d+)", line)) / n for k in NUMBERS}
        mb = {k: (b["counts"][k][1] - a["counts"][k][1]) / 1e6 / n for k in ("data", "log")}
        pages = {k: (b["counts"]["pages"][k] - a["counts"]["pages"][k]) / n for k in names}
        whole = text.count("a whole collection is copied")
        print(f"   {r1:9} {(r1 - r0) / (t1 - t0):7.0f} {len(lines):5} {(r1 - r0) / n:8.0f} | {mb['data']:6.1f} {mb['log']:6.1f} "
              f"{(b['disk_mb'] - a['disk_mb']) / n:6.1f} | " + ", ".join(f"{k} {v:.0f}" for k, v in pages.items() if v >= .5) + " | "
              + ", ".join(f"{k.replace('_ms', '').replace('_last', '')} {v:.0f}" for k, v in took.items())
              + (f" | {whole} whole copies" if whole else ""), flush=True)


def check(pid, process, primary_key):
    """Keys are found, missing keys are not, a second one is refused, also after a kill."""
    for turn in range(2):
        if int(next(iter(ask("SELECT COUNT(*) FROM t")[0].values()))) != ROWS:
            raise SystemExit("WRONG number of rows")
        for i in [1, 255, 256, 257, 65535, 65536, ROWS // 2, ROWS - 1, ROWS, *(range(777, ROWS, ROWS // 90) if primary_key else ())]:
            found = ask(f"SELECT id, amount FROM t WHERE id = {i}")
            if [(int(r["id"]), int(r["amount"])) for r in found] != [(i, i * 7919 % 1000003)]:
                raise SystemExit(f"WRONG row {i}: {found}")
        if any(ask(f"SELECT id FROM t WHERE id = {i}") for i in (0, -1, ROWS + 1, ROWS * 256, 2 ** 62)):
            raise SystemExit("WRONG: a row that does not exist")
        for i in (1, 256, ROWS // 3, ROWS) if primary_key else ():
            try:
                refused = not http("/query", {"query": f"INSERT INTO t (id, grp, amount, note) VALUES ({i}, 0, 0, 'x')"}).get("ok", True)
            except urllib.error.HTTPError as error:
                refused = error.code < 500
            if not refused:
                raise SystemExit(f"WRONG: key {i} twice")
        if turn == 0:
            subprocess.run(["kill", "-9", str(pid)])
            process.wait()
            process, pid = start(False)
    return process, pid


SHARED, STRICT, FAR = "8 clients, next numbers", "strict order, 1 client", "8 far ranges"
for name, program, way, primary_key in (("main", MAIN, SHARED, True), ("ordered", ORDERED, SHARED, True), ("main, no primary key", MAIN, SHARED, False),
                                        ("main", MAIN, STRICT, True), ("ordered", ORDERED, STRICT, True),
                                        ("ordered", ORDERED, FAR, True), ("main", MAIN, FAR, True)):
    RED = program
    process, pid = start()
    seconds, slowest, marks = load(pid, way, primary_key)
    print(f"\n==== {name}; {way}: {ROWS} rows in {seconds:.1f} s = {ROWS / seconds:.0f} rows/s, longest INSERT {slowest:.2f} s", flush=True)
    table(marks)
    began = time.time()
    http("/checkpoint", {})
    saved = time.time() - began
    time.sleep(.2)
    last = state(pid)
    print(f"   save at the end {saved:.1f} s; until saved {ROWS / (seconds + saved):.0f} rows/s, {(last['disk_mb'] - marks[0][2]['disk_mb']) * 1e6 / ROWS:.0f} bytes "
          f"written for each row, file {os.path.getsize(WORK + '/a.rdb') / 1e6:.0f} MB, CPU {last['user']:.0f} + {last['system']:.0f} s", flush=True)
    process, pid = check(pid, process, primary_key)
    print("   checked, also after a kill", flush=True)
    subprocess.run(["kill", "-9", str(pid)])
    process.wait()
print("END", flush=True)
