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



import hashlib, statistics

BEFORE, AFTER, OFFICIAL = MAIN, ORDERED, os.path.abspath("red-v1.62.27")
PROGRAMS = {"v1.62.26": os.path.abspath("red-v1.62.26"), "before": BEFORE, "after": AFTER,
            "before, B-929": os.path.abspath("red-before-distance"), "after, B-929": os.path.abspath("red-after-distance")}


def ident(front, i):
    """A UUID from its first hex digits; the rest looks random and is the same in every run."""
    text = front + hashlib.sha256(b"%d" % i).hexdigest()
    return f"{text[:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"


# kind: columns, key columns, their values for row i
KINDS = {
    "number": ("id BIGINT PRIMARY KEY", "id", lambda i: (str(i),)),
    "UUID v4": ("id UUID PRIMARY KEY", "id", lambda i: (f"'{ident('', i)}'",)),
    "UUID v7": ("id UUID PRIMARY KEY", "id", lambda i: (f"'{ident('%012x7' % (0x019400000000 + i // 20), i)}'",)),
    "customer-000123": ("id TEXT PRIMARY KEY", "id", lambda i: (f"'customer-{i:06}'",)),
    "random text": ("id TEXT PRIMARY KEY", "id", lambda i: (f"'{hashlib.sha256(b'%d' % i).hexdigest()[:24]}'",)),
    "(tenant, number)": ("tenant BIGINT NOT NULL, num BIGINT NOT NULL", "tenant, num", lambda i: (str(i % 20), str(i // 20))),
}


def insert(kind, ids):
    _, names, key = KINDS[kind]
    return f"INSERT INTO t ({names}, amount, note) VALUES " + ", ".join(
        f"({', '.join(key(i))}, {i * 7919 % 1000003}, '{i * 2654435761 % 2**32:032x}')" for i in ids)


def where(kind, i):
    _, names, key = KINDS[kind]
    return " AND ".join(f"{n} = {v}" for n, v in zip(names.split(", "), key(i)))


def create(kind):
    ask(f"CREATE TABLE t ({KINDS[kind][0]}, amount BIGINT, note TEXT)")
    if "," in KINDS[kind][1]:
        ask("CREATE UNIQUE INDEX t_pair ON t (tenant, num) USING HASH")


def send(body):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}/query", body, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=900) as answer:
        found = json.load(answer)
    if not found.get("ok", True):
        raise RuntimeError(str(found)[:400])


def fill(pid, kind, first, last, clients, batch=BATCH):
    """All statements are written before the clock starts, so that Python does not limit the load."""
    ready = [json.dumps({"query": insert(kind, range(at, min(at + batch, last + 1)))}).encode() for at in range(first, last + 1, batch)]
    left, lock, broken, waits, done = iter(ready), threading.Lock(), [], [], [0]

    def work():
        while not broken:
            with lock:
                body = next(left, None)
            if body is None:
                return
            began = time.time()
            try:
                send(body)
            except BaseException as error:  # noqa: BLE001
                broken.append(error)
                return
            waits.append(time.time() - began)
            with lock:
                done[0] += batch

    threads = [threading.Thread(target=work, daemon=True) for _ in range(clients)]
    marks, began = [(0, time.time(), state(pid), os.path.getsize(WORK + "/log"))], time.time()
    [t.start() for t in threads]
    while any(t.is_alive() for t in threads):
        if done[0] >= marks[-1][0] + MARK:
            marks.append((done[0], time.time(), state(pid), os.path.getsize(WORK + "/log")))
        time.sleep(.02)
    if broken:
        raise SystemExit(f"load of {kind}: {broken[0]!r}")
    waits.sort()
    return time.time() - began, waits, marks


def refused(sql):
    try:
        return not http("/query", {"query": sql}).get("ok", True)
    except urllib.error.HTTPError as error:
        return error.code < 500


def right(kind, rows, few=False):
    """Every key asked for is there once with its value, no other is, and none can be taken twice."""
    if int(next(iter(ask("SELECT COUNT(*) FROM t")[0].values()))) != rows:
        raise SystemExit(f"WRONG number of rows, {kind}")
    slowest = 0.0
    for i in [1, rows] if few else [1, 255, 256, 257, 65535, 65536, rows - 1, rows, *range(777, rows, rows // 90)]:
        began = time.time()
        found = ask(f"SELECT amount FROM t WHERE {where(kind, i)}")
        slowest = max(slowest, time.time() - began)
        if [int(r["amount"]) for r in found] != [i * 7919 % 1000003]:
            raise SystemExit(f"WRONG row {i}, {kind}: {found}")
    for i in (rows + 1,) if few else (rows + 1, rows + 20, rows * 7):
        if ask(f"SELECT amount FROM t WHERE {where(kind, i)}"):
            raise SystemExit(f"WRONG: row {i} does not exist, {kind}")
    for i in (rows,) if few else (1, 256, rows // 3, rows):
        began = time.time()
        if not refused(insert(kind, [i])):
            raise SystemExit(f"WRONG: key {i} twice, {kind}")
        slowest = max(slowest, time.time() - began)
    return slowest


def kill(process, pid):
    subprocess.run(["kill", "-9", str(pid)])
    process.wait()


def use(program, fresh=True):
    global RED
    RED = program
    began = time.time()
    process, pid = start(fresh)
    return process, pid, time.time() - began


def whole(name, program, kind, clients, rows, detail):
    process, pid, _ = use(program)
    create(kind)
    seconds, waits, marks = fill(pid, kind, 1, rows, clients)
    began = time.time()
    http("/checkpoint", {})
    saved = time.time() - began
    time.sleep(.2)
    last = state(pid)
    each = (last["disk_mb"] - marks[0][2]["disk_mb"]) * 1e6 / rows
    print(f"{name}; {kind}; {clients} clients: {rows} rows, {rows / seconds:.0f} rows/s, until saved {rows / (seconds + saved):.0f}; INSERT middle "
          f"{waits[len(waits) // 2] * 1000:.0f} ms, 99% {waits[int(len(waits) * .99)] * 1000:.0f}, longest {waits[-1] * 1000:.0f}; {each:.0f} bytes written "
          f"for each row, file {os.path.getsize(WORK + '/a.rdb') / 1e6:.0f} MB, CPU {last['user']:.1f} + {last['system']:.1f} s", flush=True)
    if detail:
        table(marks)
    right(kind, rows)
    kill(process, pid)
    process, pid, _ = use(program, False)
    right(kind, rows)
    kill(process, pid)
    return rows / (seconds + saved), each, last["user"] + last["system"]


def grow():
    for kind, clients in (("number", 8), ("number", 48), ("UUID v7", 8), ("customer-000123", 8), ("(tenant, number)", 8)):
        for name, program in (("before", BEFORE), ("after", AFTER)):
            whole(name, program, kind, clients, 2_000_000, True)
        print()


def random_keys():
    for kind in ("UUID v4", "random text"):
        found = {"before": [], "after": []}
        for turn in range(6):
            for name in (("before", "after"), ("after", "before"))[turn % 2]:
                found[name].append(whole(name, {"before": BEFORE, "after": AFTER}[name], kind, 8, 1_000_000, turn == 0))
        for at, what in enumerate(("rows/s until saved", "bytes written for each row", "CPU seconds")):
            pairs = [a[at] / b[at] for a, b in zip(found["after"], found["before"])]
            print(f"== {kind}, {what}: after / before, middle {statistics.median(pairs):.3f}, all {' '.join(f'{p:.3f}' for p in pairs)}", flush=True)


def back():
    kind, rows = "number", 1_000_000
    print("-- a folder of the new program goes back to the official v1.62.27")
    process, pid, _ = use(AFTER)
    create(kind)
    fill(pid, kind, 1, rows, 8)
    http("/checkpoint", {})
    fill(pid, kind, rows + 1, rows + 5000, 8)
    kill(process, pid)
    rows += 5000
    shutil.rmtree(WORK + ".new", True)
    shutil.copytree(WORK, WORK + ".new")
    for by_hand in (True, False):
        shutil.rmtree(WORK, True)
        shutil.copytree(WORK + ".new", WORK)
        process, pid, took = use(OFFICIAL, False)
        print(f"   v1.62.27 answers {took:.1f} s after its start", flush=True)
        slowest = right(kind, rows, few=True)
        print(f"   before its first checkpoint all answers are right, the slowest took {slowest:.2f} s", flush=True)
        began = time.time()
        if by_hand:
            http("/checkpoint", {})
            more = rows
            print(f"   its first checkpoint, asked for: {time.time() - began:.1f} s")
        else:
            more = rows + 520
            waits = []
            for i in range(rows + 1, rows + 21):
                began = time.time()
                ask(insert(kind, [i]))
                waits.append(time.time() - began)
            print(f"   20 INSERTs of one row: middle {statistics.median(waits):.2f} s, longest {max(waits):.2f} s", flush=True)
            began = time.time()
            try:
                ask(insert(kind, range(rows + 21, more + 1)))
                answer = "stored"
            except urllib.error.HTTPError as error:
                answer = f"HTTP {error.code}"
            first = time.time() - began
            while int(next(iter(ask("SELECT COUNT(*) FROM t")[0].values()))) != more:
                if time.time() - began > 1500:
                    raise SystemExit("the INSERT of 500 rows never ended")
                time.sleep(1)
            print(f"   an INSERT of 500 rows: answer {answer} after {first:.0f} s, its rows are there after {time.time() - began:.0f} s", flush=True)
            began = time.time()
            http("/checkpoint", {})
            print(f"   then the first checkpoint: {time.time() - began:.1f} s", flush=True)
        print(f"   then: slowest of all answers {right(kind, more):.3f} s", flush=True)
        kill(process, pid)
    process, pid, took = use(AFTER, False)
    print(f"   back in the new program, {took:.1f} s: slowest answer {right(kind, more):.3f} s", flush=True)
    fill(pid, kind, more + 1, more + 100_000, 8)
    http("/checkpoint", {})
    print(f"   after 100,000 more rows: {right(kind, more + 100_000):.3f} s", flush=True)
    kill(process, pid)

    print("-- a folder of the official v1.62.27 opens in the new program")
    rows = 1_000_000
    process, pid, _ = use(OFFICIAL)
    create(kind)
    fill(pid, kind, 1, rows, 8)
    http("/checkpoint", {})
    kill(process, pid)
    size = os.path.getsize(WORK + "/log")
    process, pid, took = use(AFTER, False)
    print(f"   answers {took:.1f} s after the start, slowest answer {right(kind, rows):.3f} s", flush=True)
    seconds, waits, _ = fill(pid, kind, rows + 1, rows + 200_000, 8)
    http("/checkpoint", {})
    with open(WORK + "/log", "rb") as log:
        log.seek(size)
        copies = re.findall(r"whole collection is copied|republishes a whole collection", log.read().decode(errors="replace"))
    print(f"   200,000 more rows: {200_000 / seconds:.0f} rows/s, longest INSERT {waits[-1]:.2f} s, whole copies of the table: {len(copies)}, "
          f"slowest answer {right(kind, rows + 200_000):.3f} s", flush=True)
    kill(process, pid)


def big():
    """Four clients, statements of 10,000 rows: what the checkpoints inside a fast load cost."""
    rows, found = 1_000_000, {name: [] for name in PROGRAMS}
    for turn in range(6):
        for name in list(PROGRAMS)[::1 if turn % 2 else -1]:
            process, pid, _ = use(PROGRAMS[name])
            create("number")
            seconds, waits, marks = fill(pid, "number", 1, rows, 4, 10_000)
            inside = open(WORK + "/log", errors="replace").read().count("volume delta checkpoint completed")
            began = time.time()
            http("/checkpoint", {})
            saved = time.time() - began
            time.sleep(.2)
            last = state(pid)
            each = (last["disk_mb"] - marks[0][2]["disk_mb"]) * 1e6 / rows
            found[name].append((rows / seconds, rows / (seconds + saved), each, last["user"] + last["system"]))
            print(f"{turn} {name:14}: {rows / seconds:.0f} rows/s, until saved {rows / (seconds + saved):.0f}, checkpoints inside the load {inside}, longest INSERT "
                  f"{waits[-1]:.2f} s, last save {saved:.2f} s, {each:.0f} bytes written for each row, CPU {last['user']:.1f} + {last['system']:.1f} s", flush=True)
            right("number", rows)
            kill(process, pid)
    for name, runs in found.items():
        print(f"== {name:14} middle: " + ", ".join(f"{what} {statistics.median(column):.1f}" for what, column in
                                                  zip(("rows/s", "rows/s until saved", "bytes for each row", "CPU s"), zip(*runs))))


{"big": big, "grow": grow, "random": random_keys, "back": back}[sys.argv[4]]()
print("END", flush=True)
