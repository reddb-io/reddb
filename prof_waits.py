"""Where a transaction with one-row UPDATEs spends its CPU time. usage: prof_tx.py ROWS PG_BIN RED
Needs perf, sudo, and a program with symbols and frame pointers. No speed claim from the sampled runs."""
import collections, os, re, subprocess, sys, tempfile, time
import psycopg2

ROWS, PG, RED = int(sys.argv[1]), sys.argv[2], os.path.abspath(sys.argv[3])
PORT = 56400
KEY = f"\\set a random(0, {ROWS // 48 - 1}) * 48 + :client_id\n\\set b random(0, {ROWS // 48 - 1}) * 48 + :client_id\n"
UPDATE = "UPDATE t SET amount = amount + 1 WHERE id = :{};\n"
LOADS = {
    "alone": KEY + UPDATE.format("a"),
    "empty": "BEGIN;\nCOMMIT;\n",
    "read": KEY + "BEGIN;\nSELECT amount FROM t WHERE id = :a;\nCOMMIT;\n",
    "one": KEY + "BEGIN;\n" + UPDATE.format("a") + "COMMIT;\n",
    "two": KEY + "BEGIN;\n" + UPDATE.format("a") + UPDATE.format("b") + "COMMIT;\n",
    "alone again": KEY + UPDATE.format("a"),
}
TICK = os.sysconf("SC_CLK_TCK")

def connect():
    c = psycopg2.connect(host="127.0.0.1", port=PORT, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()

def cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / TICK

def load(folder, name, clients, seconds):
    open(f"{folder}/script.sql", "w").write(LOADS[name])
    r = subprocess.run([f"{PG}/pgbench", "-n", "-M", "simple", "-h", "127.0.0.1", "-p", str(PORT), "-U", "reddb", "-c", str(clients), "-j", str(min(clients, 2)), "-T", str(seconds), "-f", f"{folder}/script.sql", "reddb"], capture_output=True, text=True, timeout=seconds + 300)
    if r.returncode: print("FAILED", name, r.stderr[-600:], flush=True)
    return int(re.search(r"transactions actually processed: (\d+)", r.stdout)[1]), float(re.search(r"tps = ([\d.]+)", r.stdout)[1])

def clean(symbol):
    symbol = re.sub(r"\+0x[0-9a-f]+$", "", symbol); symbol = re.sub(r"::h[0-9a-f]{16}$", "", symbol)
    symbol = re.sub(r"reddb_server::|reddb_engine::|alloc::|core::", "", symbol)
    return symbol[:150]

def stacks(data):
    """Each sample as a list of functions, the outermost first."""
    text = subprocess.Popen(["perf", "script", "-i", data, "-F", "comm,tid,ip,sym"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    now = []
    for line in text.stdout:
        if not line.strip():
            if now: yield now[::-1]
            now = []
        elif line[0].isspace():
            part = line.strip().split(" ", 1)
            if len(part) == 2: now.append(clean(part[1]))
    if now: yield now[::-1]

def tree(samples, per):
    """The call tree without the steps that only pass on their whole time."""
    def show(items, depth, name):
        total = len(items)
        if total < limit or depth > 26: return
        nexts = collections.defaultdict(list)
        for s, k in items:
            if k < len(s): nexts[s[k]].append((s, k + 1))
        only = [n for n, v in nexts.items() if len(v) > 0.97 * total]
        if only and depth: show(nexts[only[0]], depth, only[0]); return
        print(f"TREE {total * per:7.0f} us {'  ' * depth}{name}")
        for n, v in sorted(nexts.items(), key=lambda x: -len(x[1])): show(v, depth + 1, n)
    limit = max(1, 0.012 * len(samples)); show([(s, 0) for s in samples], 0, "all")

def own(symbol):
    return re.match(r"<*(&?mut )?(runtime|storage|wire|application|replication|transaction|service_cli|server)::", symbol) is not None

def waits(data, threads, begin, end):
    """Stacks at which a thread stopped, with the time until it went on."""
    text = subprocess.Popen(["perf", "script", "-i", data, "-F", "comm,tid,time,event,trace,ip,sym"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    stopped, head, stack, raw = {}, None, [], 0
    def finish():
        if not head: return
        now, left, state, came = head
        old = stopped.pop(came, None)
        if old and begin <= old[0] and now <= end: yield old[1], now - old[0]
        # A thread that could go on and lost its processor does not wait.
        if left in threads and not state.startswith("R"): stopped[left] = (now, stack[::-1])
    for line in text.stdout:
        # Newer versions of perf write "name:id [priority] state ==> name:id [priority]".
        found = re.search(r"([\d.]+): .*prev_pid=(\d+).*prev_state=(\S+).*next_pid=(\d+)", line) or re.search(r"([\d.]+): .*sched_switch: .*:(\d+) \[-?\d+\] (\S+) ==> .*:(\d+) \[", line)
        if raw < 6: print("RAW", line.rstrip()[:200]); raw += 1
        if found:
            yield from finish()
            head, stack = (float(found[1]), int(found[2]), found[3], int(found[4])), []
        elif line.strip() and head:
            part = line.strip().split(" ", 1)
            if len(part) == 2: stack.append(clean(part[1]))
    yield from finish()

def show_waits(folder, pid, name, clients):
    data = f"{folder}/perf.data"
    t = subprocess.Popen(["sudo", "perf", "record", "-q", "-a", "-m", "16M", "-k", "CLOCK_MONOTONIC", "-e", "sched:sched_switch", "-g", "-o", data], stderr=subprocess.PIPE, text=True)
    time.sleep(1.5); begin = time.monotonic(); done, rate = load(folder, name, clients, 4); end = time.monotonic()
    threads = {int(x) for x in os.listdir(f"/proc/{pid}/task")}
    subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); print(t.communicate(timeout=120)[1][-300:]); subprocess.run(["sudo", "chmod", "a+r", data])
    where, whole, total, count = collections.Counter(), collections.Counter(), 0.0, 0
    for stack, seconds in waits(data, threads, begin, end):
        mine = [s for s in stack if own(s)]
        if not mine: where["(no own function: idle)"] += seconds; continue
        total += seconds; count += 1
        where[" > ".join(mine[-4:])] += seconds
        whole.update({s: seconds for s in set(mine)})
    if not count: print("FAILED no waits found", flush=True); sys.exit(1)
    each = 1e6 / max(done, 1)
    print(f"WAITS {name} | {clients} clients: {rate:,.0f}/s, {count} waits in own functions, {total * each:.0f} us each", flush=True)
    for n, c in where.most_common(25): print(f"WAIT {c * each:9.0f} us {n}")
    for n, c in whole.most_common(60): print(f"WAITWHOLE {c * each:9.0f} us {n}")
    subprocess.run(["sudo", "rm", "-f", data])

with tempfile.TemporaryDirectory() as folder:
    p = subprocess.Popen([RED, "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{PORT}", "--http-bind", f"127.0.0.1:{PORT + 1}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(300):
        try: cur = connect(); break
        except psycopg2.Error: time.sleep(0.1)
    cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    cur.execute("CREATE INDEX t_code ON t (code) USING BTREE")
    for a in range(0, ROWS, 1000):
        cur.execute("INSERT INTO t (id, code, amount, note) VALUES " + ", ".join(f"({i}, {i}, 1, 'note {i}')" for i in range(a, a + 1000)))
    print("FILLED", flush=True)
    if "waits" in sys.argv:
        for name, clients in (("two", 48), ("two", 48), ("alone", 48), ("two", 8), ("two", 1)): show_waits(folder, p.pid, name, clients)
        p.terminate(); p.wait(timeout=300); print("RESULT done", flush=True); sys.exit(0)
    for name in LOADS:
        for clients in (1, 8, 48):
            for turn in range(3):
                before = cpu(p.pid); done, rate = load(folder, name, clients, 5)
                print(f"PLAIN {name} | {clients} clients | turn {turn}: {rate:,.0f}/s, server CPU {(cpu(p.pid) - before) / max(done, 1) * 1e6:.0f} us each", flush=True)
    print("ROWS", ROWS, flush=True)
    events = ["context-switches"] + [e for e in ("io_uring:io_uring_submit_req", "io_uring:io_uring_submit_sqe", "io_uring:io_uring_queue_async_work", "block:block_rq_issue", "jbd2:jbd2_commit_flushing")
        if not subprocess.run(["sudo", "test", "-d", "/sys/kernel/tracing/events/" + e.replace(":", "/")]).returncode]
    calls = ["io_uring_enter", "fsync", "fdatasync", "sync_file_range", "pwrite64", "pwritev", "write", "pread64", "futex", "sendto", "recvfrom", "sched_yield"]
    for name, clients in (("empty", 1), ("read", 1), ("alone", 1), ("one", 1), ("two", 1), ("alone", 8), ("two", 8), ("alone", 48), ("two", 48)):
        t = subprocess.Popen(["sudo", "perf", "stat", "-x", ",", "-e", ",".join(events + [f"syscalls:sys_enter_{c}" for c in calls]), "-p", str(p.pid)], stderr=subprocess.PIPE, text=True)
        time.sleep(1); done, rate = load(folder, name, clients, 5)
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); lines = [l.split(",") for l in t.communicate(timeout=60)[1].splitlines()]
        print(f"CALLS {name} | {clients} clients, each: " + ", ".join(f"{l[2].split('sys_enter_')[-1]} {int(l[0]) / max(done, 1):.2f}" for l in lines if len(l) > 2 and l[0].isdigit() and int(l[0])), flush=True)
    for name, clients in (("two", 48), ("two", 8), ("one", 48)) if "plain" not in sys.argv else ():
        data = f"{folder}/perf.data"
        t = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F", "997", "-g", "-p", str(p.pid), "-o", data], stderr=subprocess.PIPE, text=True)
        time.sleep(1.5); before = cpu(p.pid); done, rate = load(folder, name, clients, 12); used = cpu(p.pid) - before
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); print(t.communicate(timeout=60)[1][-300:]); subprocess.run(["sudo", "chmod", "a+r", data])
        samples = list(stacks(data)); per = used / max(done, 1) * 1e6 / max(len(samples), 1)
        print(f"PROFILE {name} | {clients} clients: {rate:,.0f}/s, {used / max(done, 1) * 1e6:.0f} us each, {len(samples)} samples", flush=True)
        whole, own = collections.Counter(), collections.Counter()
        for s in samples: whole.update(set(s)); own[s[-1]] += 1
        for n, c in own.most_common(45): print(f"SELF {c * per:7.0f} us {n}")
        for n, c in whole.most_common(130): print(f"WHOLE {c * per:7.0f} us {n}")
        tree(samples, per); subprocess.run(["sudo", "rm", "-f", data])
    for name, clients in (("two", 48), ("two", 8), ("two", 1)): show_waits(folder, p.pid, name, clients)
    p.terminate(); p.wait(timeout=300)
print("RESULT done", flush=True)
