"""flushes.py CLIENT RED DISK TRACE: what one confirmed write waits for on a slow disk.

16 tables with 12,500 rows. One-row statements from 1, 12 and 48 connections, on a server
alone, on a primary and inside BEGIN ... COMMIT. For every case: the speed, the times, and
from the kernel every flush of a file (which file, how long) and every write to it.
DISK is the block device of the folder, TRACE is "yes" or "no". Loopback, made-up data."""
import collections, json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT, RED, DISK, TRACE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3], sys.argv[4] == "yes"
PORT, ROWS, WARM, TABLES, SECONDS = 16100, 12_500, 3, 16, 12
WORK = os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
FIRST = [10_000_000]


def http(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")


def log():
    return re.sub(r"\x1b\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read())


def start(role, slots, window):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    env = dict(ENV, RUST_LOG="info")
    if window:
        env["REDDB_GROUP_COMMIT_WINDOW_US"] = window
    out = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", RED, "server", f"--path={WORK}/a.rdb", "--no-auth", "--role", role,
                                *(["--http-max-handlers", "768", "--http-execution-workers", str(slots)] if slots else []),
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=env, stdout=out, stderr=out, cwd=WORK)
    for _ in range(600):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            break
        except OSError:
            time.sleep(.1)
    else:
        process.kill()
    if process.poll() is not None:
        raise SystemExit("does not start: " + log()[-1500:])
    for table in range(TABLES):
        ask(f"CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{table} (id, grp, amount, note) VALUES " + ",".join(
                f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)))
    http("/checkpoint", {})
    time.sleep(2)
    for line in log().splitlines():
        if "io_execution_workers" in line or "storage_tier" in line:
            print("ENVELOPE", line.strip()[:500])
    return process


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


def flushed():
    """Flushes that reached the device under the slow one."""
    fields = open(f"/sys/block/{DISK}/stat").read().split()
    return int(fields[15]) if len(fields) > 15 else -1


def door():
    """Waits for a place, and their sum in microseconds, as the server counts them."""
    text = http("/metrics")
    return [sum(float(l.split()[-1]) for l in text.splitlines() if l.startswith("reddb_execution_admission_class_" + name)) for name in ("queued_total", "wait_us_total")]


def middle(values, part=.5):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * part))] if values else 0


def names(process):
    """The files of the server by inode and by descriptor, without a socket."""
    inodes, descriptors = {}, {}
    for folder, _, files in os.walk(WORK):
        for file in files:
            try:
                inodes[str(os.stat(os.path.join(folder, file)).st_ino)] = file
            except OSError:
                pass
    for fd in os.listdir(f"/proc/{process.pid}/fd"):
        try:
            target = os.readlink(f"/proc/{process.pid}/fd/{fd}")
        except OSError:
            continue
        if target.startswith(WORK) and not target.endswith("/log"):
            descriptors[fd] = os.path.basename(target)
    return inodes, descriptors


def flushes(text, writes, seconds, title, inodes, descriptors):
    """Lines of the kernel: S ns thread inode, E ns thread, W ns thread bytes descriptor."""
    open_, done, wrote = {}, collections.defaultdict(list), collections.defaultdict(list)
    order, spans = [], collections.defaultdict(list)
    for line in text.splitlines():
        p = line.split(None, 5)
        if len(p) > 3 and p[0] == "S":
            name = inodes.get(p[3], "inode " + p[3])
            open_[p[2]] = (int(p[1]), name)
            order.append("flush " + name)
        elif len(p) > 2 and p[0] == "E" and p[2] in open_:
            began, name = open_.pop(p[2])
            done[name].append((int(p[1]) - began) / 1e6)
            spans[name].append((began, int(p[1])))
        elif len(p) > 4 and p[0] == "W" and p[4] in descriptors:
            wrote[descriptors[p[4]]].append(int(p[3]))
            order.append("write " + descriptors[p[4]])
    for name, took in sorted(done.items(), key=lambda x: -len(x[1]))[:6]:
        near = sorted(spans[name])
        gaps = [(b[0] - a[1]) / 1e6 for a, b in zip(near, near[1:])]
        together = sum(b[0] < a[1] for a, b in zip(near, near[1:]))
        print(f"  FLUSHED {name}: {len(took) / seconds:.1f}/s, {writes / len(took):.1f} writes each, ms p50 {middle(took):.1f} p99 {middle(took, .99):.1f}"
              f" | pause between two, ms p50 {middle(gaps):.2f} p90 {middle(gaps, .9):.2f} | overlapping {together}")
    for name, sizes in sorted(wrote.items(), key=lambda x: -len(x[1]))[:6]:
        print(f"  WROTE {name}: {len(sizes) / seconds:.1f}/s, bytes p10 {middle(sizes, .1)} p50 {middle(sizes)} p90 {middle(sizes, .9)}")
    pairs = collections.Counter(zip(order, order[1:]))
    print("  ORDER", "; ".join(f"{a} > {b}: {n}" for (a, b), n in pairs.most_common(6)), f"({title})")


def case(process, title, kind, connections, whole=False):
    env = dict(ENV, FORM="prepared", **({"TXN": "1"} if whole else {}))
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM), str(SECONDS),
                               str(ROWS), str(FIRST[0]), str(TABLES)], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    FIRST[0] += 10_000_000

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + line + client.stdout.read()[:600] + log()[-1000:])
        return int(line)

    before, used, device, waited = second(), cpu(process), flushed(), door()
    tracer = None
    if TRACE:
        # It needs a second to attach and stops by itself, so its part is counted by its own clock.
        tracer = subprocess.Popen(["sudo", "bpftrace", "-q", "trace.bt", os.environ["DEVICE_NUMBER"], str(process.pid)], stdout=open("trace.txt", "w"), stderr=open("trace.err", "w"))
    counts = [before] + [second() for _ in range(SECONDS)]
    used, device = cpu(process) - used, flushed() - device
    times, spent = (b - a for a, b in zip(waited, door()))
    done = json.loads(client.stdout.readlines()[-1])
    if client.wait():
        raise SystemExit("the client failed")
    count = counts[-1] - counts[0]
    speed = count / SECONDS
    place = {"0,100": 2, "100,0": 1}.get(kind, 1)
    print(f"CASE {title}: {speed:.0f}/s, ms p50 {done['p50_us'][place] / 1000:.1f} p99 {done['p99_us'][place] / 1000:.1f} longest {done['longest_us'][place] / 1000:.0f}, "
          f"cpu {used / max(count, 1) * 1e6:.0f} us, device flushes {device / SECONDS:.1f}/s, waited for a place {times / max(count, 1):.2f} times and {spent / max(count, 1) / 1000:.1f} ms for each, a second {[b - a for a, b in zip(counts, counts[1:])]}", flush=True)
    if tracer:
        try:
            tracer.wait(30)
        except subprocess.TimeoutExpired:
            subprocess.run(["sudo", "pkill", "bpftrace"])
            tracer.wait(30)
        text = open("trace.txt", errors="replace").read()
        text = "\n".join(sorted((l for l in text.splitlines() if l[:2] in ("S ", "E ", "W ")), key=lambda l: int(l.split()[1])))
        times = [int(l.split()[1]) for l in text.splitlines() if l[:2] in ("S ", "E ", "W ")]
        if len(times) < 10:
            raise SystemExit("NO TRACE " + open("trace.err").read()[:1500])
        seconds = (max(times) - min(times)) / 1e9
        part = {"50,0": .5}.get(kind, 1)
        flushes(text, speed * seconds * part, seconds, title, *names(process))
    sys.stdout.flush()
    time.sleep(1)


def server(role, slots, window, cases):
    name = f"{role}, {slots or 'usual'} slots" + (f", window {window}" if window else "")
    process = start(role, slots, window)
    limit = [l.split()[1] for l in http("/metrics").splitlines() if l.startswith("reddb_execution_active_limit ")]
    print("SERVER", name, "| places in use", limit, flush=True)
    if slots and limit != [str(slots)]:
        raise SystemExit("the setting has no effect")
    for kind, connections, whole in cases:
        word = {"100,0": "UPDATE", "0,100": "INSERT", "50,0": "UPDATE half, reads half"}[kind]
        case(process, f"{name} | {word}{' in BEGIN' if whole else ''} | {connections}", kind, connections, whole)
    process.terminate()
    try:
        process.wait(120)
    except subprocess.TimeoutExpired:
        process.kill()
        print("DID NOT STOP", name)
    shutil.copy(WORK + "/log", f"server-{int(time.time())}.log")


U, I, M = "100,0", "0,100", "50,0"
if TRACE:
    server("standalone", 0, "", [(U, 1, False), (U, 12, False), (U, 48, False), (I, 48, False), (M, 48, False), (U, 1, True), (U, 12, True), (U, 48, True)])
    server("standalone", 96, "", [(U, 12, False), (U, 48, False), (I, 48, False), (M, 48, False), (U, 48, True)])
    server("primary", 0, "", [(U, 1, False), (U, 12, False), (U, 48, False), (U, 48, True)])
    server("primary", 96, "", [(U, 48, False), (U, 48, True)])
    server("standalone", 0, "0", [(U, 12, False), (U, 48, False)])
    server("standalone", 96, "0", [(U, 12, False), (U, 48, False)])
else:
    # Does the larger number cost anything on a fast disk? Both orders.
    for slots in (0, 96, 96, 0):
        server("standalone", slots, "", [(U, 48, False), (I, 48, False), (M, 48, False)])
print("END")
