"""rights.py CLIENT TURNS name=RED ...: what a login costs one statement in CPU, and where.

A table with 200,000 rows is saved once. Then one-row INSERTs or UPDATEs by key,
1, 16 or 48 connections, without and with a login. The CPU of the server process is
divided by the writes of the same 15 seconds. Both programs in alternating order,
a new server for every case. Loopback, made-up data."""
import urllib.error, json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, WARM = 16100, 1
ROWS, TABLES = 12_500, 16
WORK = os.path.abspath("work")
PERF = os.environ["PERF"]
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | dict(RUST_LOG="info,reddb_server::storage::unified::store::impl_pages=debug")


def http(path, body=None, token=""):
    head = {"content-type": "application/json"} | ({"authorization": "Bearer " + token} if token else {})
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), head)
    with urllib.request.urlopen(request, timeout=300) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql, token):
    found = http("/query", {"query": sql}, token)
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def start(red, login, cache):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log, env, word = open(WORK + "/log", "ab"), dict(ENV), secrets.token_urlsafe(18)
    if login:
        env |= dict(REDDB_AUTH="true", REDDB_REQUIRE_AUTH="true", REDDB_VAULT="true", REDDB_BOOTSTRAP_PRESET="production",
                    REDDB_BOOTSTRAP_CERT_OUT=WORK + "/cert.pem", REDDB_USERNAME="admin", REDDB_PASSWORD=word)
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", *([] if login else ["--no-auth"]),
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=env, stdout=log, stderr=log, cwd=WORK)
    for _ in range(400):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            if not login:
                return process, "", ""
            admin = http("/auth/login", dict(username="admin", password=word))["token"]
            http("/auth/users", dict(username="bench", password=word, role="write"), admin)
            return process, admin, http("/auth/login", dict(username="bench", password=word))["token"]
        except OSError as error:
            why = error
            time.sleep(.1)
    raise SystemExit(f"does not start: {why} " + open(WORK + "/log", errors="replace").read()[-1500:])


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return [int(x) / os.sysconf("SC_CLK_TCK") for x in fields[11:13]]


def switches(process):
    total = 0
    for task in os.listdir(f"/proc/{process.pid}/task"):
        try:
            total += sum(int(l.split()[1]) for l in open(f"/proc/{process.pid}/task/{task}/status") if "ctxt_switches" in l)
        except OSError:
            pass
    return total


def disk(process):
    return {k: int(v) for k, v in (l.split(": ") for l in open(f"/proc/{process.pid}/io"))}



def begin(red, who, cache):
    process, admin, token = start(red, who != "no login", cache)
    for table in range(TABLES):
        ask(f"CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", admin)
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{table} (id, grp, amount, note) VALUES " + ",".join(
                f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)), admin)
        if who == "user":
            for right in ("SELECT", "INSERT", "UPDATE"):
                ask(f"GRANT {right} ON TABLE t{table} TO bench", admin)
    asked, answers = time.time(), []
    while time.time() - asked < 1500:
        try:
            http("/checkpoint", {}, admin)
            break
        except urllib.error.HTTPError as error:
            answers.append((round(time.time() - asked, 1), error.code, error.read().decode(errors="replace")[:240]))
            time.sleep(5)
    done = saves()
    print(f"  LOAD of {TABLES} tables: the save by hand took {time.time() - asked:.1f} s; {len(answers)} refusals, first {answers[:1]}; {len(done[0])} holds, "
          f"longest {max([h[1] - h[0] for h in done[0]] or [0]):.2f} s, last {done[0][-1][2] if done[0] else ''}; {size(process)}", flush=True)
    time.sleep(2)
    for line in open(WORK + "/log", errors="replace"):
        if "storage_tier" in line:
            print("DISK", re.sub(r"\x1b\[[0-9;]*m", "", line).strip()[:400], flush=True)
    return process, admin if who == "administrator" else token


def run(process, token, kind, connections, seconds, first, profile=None, form=""):
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM),
                               str(seconds + 1), str(ROWS), str(first), str(TABLES)], env=dict(ENV, TOKEN=token, FORM=form), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + line + client.stdout.read()[:600] + open(WORK + "/log", errors="replace").read()[-1000:])
        return int(line), cpu(process), switches(process)

    before = second()
    if profile:
        subprocess.run(["sudo", PERF, "record", "-q", "-e", "cpu-clock", "-F", "2000", "-g", "--call-graph", "fp", "-p", str(process.pid),
                        "-o", profile, "--", "sleep", str(seconds - 3)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    counts = [second() for _ in range(seconds)]
    after = counts[-1]
    steps = [before, *counts]
    print("SECONDS", [b[0] - a[0] for a, b in zip(steps, steps[1:])], "cores", [round(sum(b[1]) - sum(a[1]), 1) for a, b in zip(steps, steps[1:])], flush=True)
    done = json.loads([l for l in client.stdout][-1])
    if client.wait():
        raise SystemExit("the client failed")
    count = after[0] - before[0]
    user, system = (b - a for a, b in zip(before[1], after[1]))
    return dict(per_s=round(count / seconds), cpu_us=round((user + system) / count * 1e6, 1), system_us=round(system / count * 1e6, 1),
                p50_us=done["p50_us"], p99_us=done["p99_us"], switches=round((after[2] - before[2]) / count, 2)), done["all"]


def clean(name):
    name = re.sub(r"\+0x[0-9a-f]+$", "", name)
    name = re.sub(r"::h[0-9a-f]{16}$", "", name)
    return name


def report(path, cost, title):
    """Self and inclusive share of the samples, in microseconds of one statement."""
    text = subprocess.run(["sudo", PERF, "script", "--no-inline", "-i", path, "-F", "comm,ip,sym"], capture_output=True, text=True, errors="replace").stdout
    alone, inside, total = {}, {}, 0
    for sample in text.split("\n\n"):
        lines = [l.strip().split(" ", 1) for l in sample.strip().splitlines()[1:]]
        names = [clean(l[1]) if len(l) > 1 else "?" for l in lines]
        if not names:
            continue
        total += 1
        alone[names[0]] = alone.get(names[0], 0) + 1
        for name in set(names):
            inside[name] = inside.get(name, 0) + 1
    if not total:
        print("NO SAMPLES", title)
        return
    print(f"PROFILE {title}: {total} samples, {cost} us of CPU for each statement")
    print("  us for each statement, alone")
    for name, n in sorted(alone.items(), key=lambda x: -x[1])[:45]:
        print(f"  {n / total * cost:8.1f}  {name[:170]}")
    print("  us for each statement, with everything called inside")
    for name, n in sorted(inside.items(), key=lambda x: -x[1])[:150]:
        if "reddb" in name or "sqlparser" in name:
            print(f"  {n / total * cost:8.1f}  {name[:170]}")
    print(flush=True)



def fence():
    """Locks of one table and of the whole store since the start."""
    time.sleep(.6)
    lines = [l.split() for l in open(WORK + "/log", errors="replace") if l.startswith("FENCE ")]
    return [int(x) for x in lines[-1][1:3]] if lines else [0, 0]




def again(red, process):
    """The same folder after an orderly stop."""
    process.terminate()
    process.wait(120)
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    for _ in range(1200):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            ask("SELECT id FROM t0 WHERE id = 1", "")
            return process
        except (OSError, SystemExit):
            time.sleep(.1)
    raise SystemExit("does not start again " + open(WORK + "/log", errors="replace").read()[-1500:])


def size(process):
    files = {f: round(os.path.getsize(os.path.join(d, f)) / 1e6) for d, _, fs in os.walk(WORK) for f in fs if os.path.getsize(os.path.join(d, f)) > 2e6}
    rss = next(int(l.split()[1]) // 1024 for l in open(f"/proc/{process.pid}/status") if l.startswith("VmRSS"))
    return f"memory {rss} MB, files {files}"




def window(process, load, seconds, first, profile=None):
    """One client for some seconds. The rate, the CPU of one statement, and all statements it made."""
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds + 1), str(ROWS), str(first), str(TABLES)],
                              env=dict(ENV, TOKEN="", FORM="$1"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + line + client.stdout.read()[:600])
        return int(line), sum(cpu(process))

    marks = [second()]
    if profile:
        subprocess.run(["sudo", PERF, "record", "-q", "-e", "cpu-clock", "-F", "2000", "-g", "--call-graph", "fp", "-p", str(process.pid),
                        "-o", profile, "--", "sleep", str(seconds - 1)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    marks += [second() for _ in range(seconds)]
    done = json.loads([l for l in client.stdout][-1])
    client.wait()
    count = marks[-1][0] - marks[0][0]
    return count / seconds, (marks[-1][1] - marks[0][1]) / max(count, 1) * 1e6, done


def state(process):
    log = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(WORK) for f in fs if "wal" in f) / 1e6
    status = dict(l.split(":", 1) for l in open(f"/proc/{process.pid}/status") if ":" in l)
    return log, int(status["VmRSS"].split()[0]) // 1024



import bisect, collections
from calendar import timegm

SKIP = re.compile(r"^(_*schedule|_*x64|_*futex|do_futex|x64_sys|do_syscall|entry_SYSCALL|syscall|_*pthread|parking_lot|<parking_lot|lock_api|<lock_api|std::|<std::|core::|<core::|__GI|perf_|\[unknown|do_nano|hrtimer|common_nsleep|_*clone|start_thread|io_schedule|preempt|irqentry|asm_|sysvec|exit_to|<T as|alloc::|<alloc::|_*sched|__lll|ep_poll|do_epoll|trace|__trace|__bpf|finish_task|_raw|rwsem|_*down|\?|<unknown)")
KERNEL = re.compile("fsync|fdatasync|epoll|nanosleep|write_iter|read_iter|tcp_|futex_wait")


def saves():
    """[hold begins, hold ends, phases] and [save begins, save ends], seconds since 1970, from the server log."""
    holds, whole, other = [], [], collections.Counter()
    for x in re.sub(r"\x1b\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read()).splitlines():
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)Z", x)
        if not m:
            continue
        t = timegm(time.strptime(m[1], "%Y-%m-%dT%H:%M:%S")) + float(m[2])
        if h := re.search(r"checkpoint held writers held_ms=(\d+)", x):
            holds.append((t - int(h[1]) / 1000, t, {k: int(v) for k, v in re.findall(r"(\w+)_ms=(\d+)", x)}))
        elif h := re.search(r"reddb::checkpoint: .*completed elapsed_ms=(\d+)", x):
            whole.append((t - int(h[1]) / 1000, t))
        elif "checkpoint" in x:
            other[re.sub(r"[0-9.]+", "#", x[28:])[:110]] += 1
    return holds, whole, other


def numbers():
    out = {}
    for line in str(http("/metrics")).split("\n"):
        if re.match(r"reddb_(checkpoint|write_governor|wal|governor)", line):
            name, value = line.rsplit(" ", 1)
            out[name] = float(value)
    return out


def threads_of(process):
    return {int(t) for t in os.listdir(f"/proc/{process.pid}/task")}


def off_cpu(path, offset, state_of, tids, title):
    """Where the threads of the server wait: the average number of threads in each place, by what a save does at that time."""
    text = subprocess.Popen(["sudo", PERF, "script", "--no-inline", "-i", path, "-F", "comm,tid,time,event,trace,ip,sym", "--ns"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    away, spent = {}, collections.defaultdict(collections.Counter)
    edges = [e for e, _ in state_of]
    seen = dict(first=None, last=None, count=0)

    def add(a, b, where):
        """Share the time among the states a save was in."""
        a, b = a + offset, b + offset
        i = bisect.bisect_right(edges, a) - 1
        while a < b:
            end = min(b, edges[i + 1]) if i + 1 < len(edges) else b
            spent[state_of[i][1] if i >= 0 else "outside"][where] += end - a
            a = end
            i += 1

    def back(tid, at):
        if tid in away:
            add(away[tid][0], at, away.pop(tid)[1])

    def close(event, stack):
        if not event:
            return
        comm, tid, at, state, new = event
        seen["first"], seen["last"] = seen["first"] or at, at
        seen["count"] += 1
        if tid in tids:
            names = [clean(n) for n in stack]
            kernel = next((n for n in names if KERNEL.search(n)), "")
            useful = [re.sub(r"<([^<>]|<[^<>]*>)*>", "<>", n) for n in names if not SKIP.match(n) and n != kernel]
            useful = [n for n in useful if "reddb" in n or "tokio" in n][:6] or useful[:3]
            away[tid] = (at, f"{re.sub(r'[0-9-]+$', '', comm)} {state} {kernel} | " + " < ".join("::".join(n.split("::")[-3:]) for n in useful))
        back(new, at)

    event, stack, strange = None, [], []
    for line in text.stdout:
        if "sched_switch:" in line:
            close(event, stack)
            event, stack = None, []
            m = re.match(r"\s*(.+?)\s+(\d+)\s+(?:\[\d+\]\s+)?(\d+\.\d+):\s+(?:\d+\s+)?sched:sched_switch:\s*(.*)", line)
            n = m and (re.search(r"next_pid=(\d+)", m[4]) or re.search(r"==> .+?:(\d+) \[", m[4]))
            if not n:
                strange.append(line.strip()[:200])
                continue
            s = re.search(r"prev_state=(\S+)", m[4]) or re.search(r"\] (\S+) ==>", m[4])
            event = (m[1], int(m[2]), float(m[3]), s[1] if s else "?", int(n[1]))
        elif line.strip():
            part = line.strip().split(" ", 1)
            if len(part) > 1:
                stack.append(part[1])
    close(event, stack)
    if not seen["count"]:
        print("NO WAITS", title, strange[:3])
        return
    # Threads that did not come back within the recording waited until its end.
    for begun, where in away.values():
        add(begun, seen["last"], where)
    print(f"WAITS {title}: {seen['count']} switches in {seen['last'] - seen['first']:.1f} s, {len(strange)} lines not understood {strange[:1]}")
    length = collections.Counter()
    for (a, s), (b, _) in zip(state_of, state_of[1:]):
        length[s] += max(0, min(b, seen["last"] + offset) - max(a, seen["first"] + offset))
    for s in length:
        if length[s] < .05:
            continue
        print(f"  -- {s}: {length[s]:.2f} s; average number of threads waiting there")
        for where, seconds_ in spent[s].most_common(36):
            print(f"   {seconds_ / length[s]:7.2f}  {where[:360]}")
    sys.stdout.flush()


def states(holds, whole, begin, end):
    """What a save does at each moment: 'held', 'just after' (0.2 s), 'beside' a save that holds nobody, 'none'."""
    marks = {begin, end}
    for h in holds:
        marks |= {h[0], h[1], h[1] + .2}
    for w in whole:
        marks |= {w[0], w[1]}
    marks = sorted(m for m in marks if begin <= m <= end)
    out = []
    for a, b in zip(marks, marks[1:]):
        m = (a + b) / 2
        s = ("held" if any(h[0] <= m < h[1] for h in holds) else "just after" if any(h[1] <= m < h[1] + .2 for h in holds)
             else "beside" if any(w[0] <= m < w[1] for w in whole) else "none")
        if not out or out[-1][1] != s:
            out.append((a, s))
    return out + [(end, "end")]


def ticks(path):
    rows = [list(map(int, line.split())) for line in open(path)]
    return [(a[0] / 1e6, b[0] / 1e6, [y - x for x, y in zip(a[1:4], b[1:4])], b[4:7]) for a, b in zip(rows, rows[1:]) if b[0] > a[0]]


def show(title, rows, holds, whole, before, after, cores):
    begin, end = rows[0][0], rows[-1][1]
    mine = [h for h in holds if h[1] > begin and h[0] < end]
    state_of = states(holds, whole, begin, end)
    edges, sums = [e for e, _ in state_of], {}
    for a, b, done, open_ in rows:
        x = sums.setdefault(state_of[bisect.bisect_right(edges, (a + b) / 2) - 1][1], [0, 0, [0, 0, 0], [0, 0, 0]])
        x[0] += b - a
        x[1] += 1
        x[2] = [p + q for p, q in zip(x[2], done)]
        x[3] = [p + q for p, q in zip(x[3], open_)]

    def d(name):
        return after.get(name, 0) - before.get(name, 0)

    held = sum(min(h[1], end) - max(h[0], begin) for h in mine)
    print(f"CASE {title}: {sum(sum(r[2]) for r in rows) / (end - begin):.0f}/s in {end - begin:.0f} s, {cores:.2f} cores; {len(mine)} holds in the log, {held:.1f} s, "
          f"by the counter {d('reddb_checkpoint_lock_holds_total'):.0f} and {d('reddb_checkpoint_lock_hold_ms_total') / 1000:.1f} s; "
          f"waits for room {d('reddb_checkpoint_volume_delta_headroom_wait_ms_total') / 1000:.1f} s together")
    for s in ("none", "beside", "just after", "held"):
        if s in sums:
            t, n, done, open_ = sums[s]
            print(f"  {s:10} {t:6.2f} s: {sum(done) / t:7.0f} statements/s (reads {done[0] / t:.0f}, UPDATE {done[1] / t:.0f}, INSERT {done[2] / t:.0f}); "
                  f"open on average: reads {open_[0] / n:.1f}, UPDATE {open_[1] / n:.1f}, INSERT {open_[2] / n:.1f}")
    # The speed by the distance from the end and from the start of a hold of more than 50 ms.
    long_ = [h for h in mine if h[1] - h[0] > .05]
    starts, ends = sorted(h[0] for h in long_), sorted(h[1] for h in long_)
    tables = [collections.defaultdict(lambda: [0, 0, 0]) for _ in range(2)]
    for a, b, done, open_ in rows:
        m = (a + b) / 2
        if any(h[0] <= m < h[1] for h in mine):
            continue
        i, j = bisect.bisect_right(ends, m) - 1, bisect.bisect_right(starts, m)
        for table, distance in zip(tables, (m - ends[i] if i >= 0 else 9, starts[j] - m if j < len(starts) else 9)):
            x = table[min(int(distance / .05), 40)]
            x[0] += b - a
            x[1] += sum(done)
            x[2] += 1
    for name, table in zip(("after the end of a hold", "before the start of a hold"), tables):
        print(f"  statements/s in steps of 50 ms {name} (number of 10 ms pieces): "
              + ", ".join(f"{k * 50}{'+' if k == 40 else ''}: {v[1] / v[0]:.0f} ({v[2]})" for k, v in sorted(table.items()) if k < 24 or k == 40))
    if mine:
        print("  holds, ms: " + " ".join(f"{(h[1] - h[0]) * 1000:.0f}" for h in mine[:70]))
        gaps = [b[0] - a[1] for a, b in zip(mine, mine[1:])]
        if gaps:
            print(f"  between two holds, ms: middle {statistics.median(gaps) * 1000:.0f}; " + " ".join(f"{g * 1000:.0f}" for g in gaps[:70]))
        phases = collections.Counter()
        for h in mine:
            phases.update(h[2])
        print("  phases of the holds together, ms:", dict(phases.most_common()))
    print("  counters:", {k.replace("reddb_checkpoint_", ""): round(d(k), 1) for k in after if d(k) > 0 and "bucket" not in k}, flush=True)
    return state_of


def mix(process, load, seconds, first, record=None):
    """One client that counts every 10 ms. `record`: (seconds from the start, length) of the waits."""
    before, began = numbers(), sum(cpu(process))
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds), str(ROWS), str(first), str(TABLES)],
                              env=dict(ENV, TOKEN="", FORM="$1", TICKS="/tmp/ticks"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    tids = threads_of(process)
    if record:
        time.sleep(record[0])
        tids |= threads_of(process)
        subprocess.run(["sudo", PERF, "record", "-q", "-e", "sched:sched_switch", "-k", "CLOCK_MONOTONIC", "-C", "0-2", "-m", "32M", "--call-graph", "fp",
                        "-o", "/tmp/waits", "--", "sleep", str(record[1])], check=True)
        tids |= threads_of(process)
    out = client.communicate()[0]
    if client.returncode:
        raise SystemExit("the client failed " + out[:800])
    done, ended = json.loads(out.strip().split("\n")[-1]), sum(cpu(process))
    return done, before, numbers(), (ended - began) / (seconds + WARM), ticks("/tmp/ticks"), tids


def inside(path, names):
    """Share of all samples of the server inside each function."""
    text = subprocess.run(["sudo", PERF, "script", "--no-inline", "-i", path, "-F", "comm,ip,sym"], capture_output=True, text=True, errors="replace").stdout
    total, hits = 0, collections.Counter()
    for sample in text.split("\n\n"):
        if not sample.strip():
            continue
        total += 1
        for name in names:
            hits[name] += name in sample
    return total, {name: round(100 * hits[name] / max(total, 1), 2) for name in names}


PLAIN = ENV
ENV = PLAIN | dict(REDDB_HTTP_HANDLER_TIMEOUT_MS="1200000", RED_HTTP_HANDLER_TIMEOUT_MS="1200000")


def save(title):
    """One save by hand: its length for the client, the time writers were held, and what the log calls its parts."""
    mark, began = len(saves()[0]), time.time()
    refused = None
    try:
        http("/checkpoint", {})
    except urllib.error.HTTPError as error:
        refused = (error.code, error.read().decode(errors="replace")[:200])
        while len(saves()[0]) == mark and time.time() - began < 1200:
            time.sleep(1)
    except OSError as error:
        refused = repr(error)[:200]
    took = time.time() - began
    time.sleep(.5)
    holds = saves()[0][mark:]
    parts = collections.Counter()
    for h in holds:
        parts.update(h[2])
    print(f"  SAVE {title}: {took:.2f} s; writers held {[round(h[1] - h[0], 3) for h in holds]} s; ms {dict(parts.most_common(6))}" + (f"; REFUSED {refused}" if refused else ""), flush=True)



import http.client as httpclient, threading

NAMES = ["catalog_snapshot", "from_db", "catalog_model_snapshot", "model_snapshot", "index_statuses", "collection_observations", "for_each_entity",
         "load_persisted_stats", "execute_table_plan_with_candidates", "CanonicalPlanner"]
# {n} changes with every statement, so that no kept answer can be used.
FORMS = {
    "by key (control)": "SELECT id, amount FROM small WHERE id = {k}",
    "plain filter": "SELECT id, amount FROM small WHERE amount = {n}",
    "calculated filter": "SELECT id, amount FROM small WHERE grp + amount = {n}",
    "calculated filter and a new name": "SELECT id, UPPER(note) AS big FROM small WHERE grp + amount = {n}",
    "filter, sorted": "SELECT id, note FROM small WHERE amount < {n} ORDER BY grp DESC, id LIMIT 10",
    "count with a filter": "SELECT COUNT(*) FROM small WHERE grp + amount = {n}",
    "rid IN": "SELECT id, amount FROM small WHERE rid IN ({r}, {q}) AND amount < {n}",
    "id IN": "SELECT id, amount FROM small WHERE id IN ({k}, {j}) AND amount < {n}",
    "join": "SELECT a.id, b.note FROM small a JOIN other b ON a.id = b.id WHERE a.id = {k} AND b.amount < {n}",
    "exists": "SELECT id FROM small WHERE amount < {n} AND EXISTS (SELECT 1 FROM other WHERE other.id = small.id AND other.id = {k})",
    "document field": "SELECT id FROM small WHERE note LIKE '%{n}%'",
    "explain": "EXPLAIN SELECT id, amount FROM small WHERE grp + amount = {n}",
}
COUNTER = iter(range(10**6, 10**9))


def fill(form, rids):
    n = next(COUNTER)
    return form.format(n=n, k=n % 100 + 1, j=(n + 7) % 100 + 1, r=rids[n % len(rids)], q=rids[(n + 3) % len(rids)])


def loop(form, rids, until, out):
    line = httpclient.HTTPConnection("127.0.0.1", PORT, timeout=120)
    times, wrong = [], None
    while time.time() < until:
        began = time.perf_counter()
        line.request("POST", "/query", json.dumps({"query": fill(form, rids)}), {"content-type": "application/json"})
        answer = line.getresponse()
        text = answer.read()
        times.append(time.perf_counter() - began)
        if answer.status != 200:
            wrong = (answer.status, text[:200])
            break
    line.close()
    out.append((times, wrong))


def measure(process, form, rids, connections, seconds, record=None):
    out, before, began = [], sum(cpu(process)), time.time()
    threads = [threading.Thread(target=loop, args=(form, rids, began + seconds, out)) for _ in range(connections)]
    for t in threads:
        t.start()
    if record:
        subprocess.run(["sudo", PERF, "record", "-q", "-e", "cpu-clock", "-F", "1000", "-g", "--call-graph", "fp", "-p", str(process.pid),
                        "-o", record, "--", "sleep", str(seconds - 1)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for t in threads:
        t.join()
    took, used = time.time() - began, sum(cpu(process)) - before
    times = sorted(x for t, _ in out for x in t)
    wrong = next((w for _, w in out if w), None)
    if wrong or not times:
        return f"REFUSED {wrong}"
    return (f"{len(times) / took:8.1f}/s, middle {statistics.median(times) * 1000:8.2f} ms, 99% {times[int(len(times) * .99)] * 1000:8.2f} ms, "
            f"server CPU {used / len(times) * 1000:7.2f} ms each")


def table(name, rows):
    ask(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", "")
    for first in range(1, rows + 1, 500):
        ask(f"INSERT INTO {name} (id, grp, amount, note) VALUES " + ",".join(
            f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, min(first + 500, rows + 1))), "")


def selects(name, red, others, record):
    process, _, _ = start(red, False, "")
    table("small", 100)
    table("other", 100)
    rids = [int(r["rid"]) for r in ask("SELECT rid, id FROM small", "")]
    done = 0
    for many in others:
        if many:
            table(f"large{many}", many - done)
            done = many
        print(f"STORE {name}: a table of 100 rows, {done} rows in other tables; {size(process)}", flush=True)
        for title, form in FORMS.items():
            measure(process, form, rids, 1, 1)
            print(f"  {title:34} 1 connection {measure(process, form, rids, 1, 5)}", flush=True)
            print(f"  {title:34} 16           {measure(process, form, rids, 16, 5)}", flush=True)
            if record and many == others[-1]:
                measure(process, form, rids, 16, 6, "/tmp/perf.form")
                total, share = inside("/tmp/perf.form", NAMES)
                print(f"     share of {total} samples, %: {share}", flush=True)
        print("  small again:", len(ask("SELECT id FROM small", "")), "rows;", size(process), flush=True)
    process.kill()
    process.wait()
    shutil.rmtree(WORK, True)


def creates(name, red, tables, record):
    """CREATE TABLE alone, no rows."""
    process, _, _ = start(red, False, "")
    mark, recorder = (time.time(), sum(cpu(process)), disk(process)), None
    for number in range(tables):
        if record and number == tables * 8 // 10:
            recorder = subprocess.Popen(["sudo", PERF, "record", "-q", "-e", "cpu-clock", "-F", "2000", "-g", "--call-graph", "fp", "-p", str(process.pid),
                                         "-o", "/tmp/perf.create", "--", "sleep", "12"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        ask(f"CREATE TABLE c{number} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", "")
        if (number + 1) % 100 == 0:
            now = (time.time(), sum(cpu(process)), disk(process))
            cost = (now[1] - mark[1]) / 100
            print(f"CREATE {name}: tables {number - 98} to {number + 1}: {(now[0] - mark[0]) * 10:7.1f} ms each, server CPU {cost * 1000:7.1f} ms each, "
                  f"written {(now[2]['write_bytes'] - mark[2]['write_bytes']) / 1e8:6.2f} MB each", flush=True)
            mark = now
    print("  holds in the log:", len(saves()[0]), size(process), flush=True)
    if recorder:
        recorder.wait()
        report("/tmp/perf.create", round(cost * 1e6), f"CREATE TABLE beside {tables} tables, {name}")
    process.kill()
    process.wait()
    shutil.rmtree(WORK, True)



# ---- What a statement costs more once its rows lie on disk ----
STATES = ["no save", "one save", "one save and a restart"]
KINDS = [("reads", "0,0", 8), ("UPDATE", "100,0", 5), ("INSERT", "0,100", 5), ("mix of H1", "15,10", 8)]


def samples(path, cost):
    """us of one statement alone and with everything called inside, by function."""
    text = subprocess.run(["sudo", PERF, "script", "--no-inline", "-i", path, "-F", "comm,ip,sym"], capture_output=True, text=True, errors="replace").stdout
    alone, inside_, total = collections.Counter(), collections.Counter(), 0
    for sample in text.split("\n\n"):
        names = [clean(l.strip().split(" ", 1)[1]) if " " in l.strip() else "?" for l in sample.strip().splitlines()[1:]]
        if names:
            total += 1
            alone[names[0]] += 1
            inside_.update(set(names))
    part = cost / max(total, 1)
    return {k: v * part for k, v in alone.items()}, {k: v * part for k, v in inside_.items()}, total


def compare(title, first, second):
    print(f"PROFILE {title}: us of one statement, before | after | more")
    for name, at, many in (("alone", 0, 45), ("with everything called inside", 1, 90)):
        a, b = first[at], second[at]
        print("  " + name)
        order = sorted(set(a) | set(b), key=lambda k: -abs(b.get(k, 0) - a.get(k, 0)))
        for k in [k for k in order if at == 0 or "reddb" in k or "sys_" in k or "fault" in k][:many]:
            print(f"  {a.get(k, 0):7.2f} | {b.get(k, 0):7.2f} | {b.get(k, 0) - a.get(k, 0):+7.2f}  {k[:170]}")
    print(flush=True)


def prepare(red, state_):
    process, _, _ = start(red, False, "")
    for t in range(TABLES):
        ask(f"CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", "")
        for first in range(1, ROWS + 1, 500):
            ask(f"INSERT INTO t{t} (id, grp, amount, note) VALUES " + ",".join(
                f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)), "")
    if state_ != "no save":
        http("/checkpoint", {})
        time.sleep(3)
    if state_.endswith("restart"):
        process = again(red, process)
        time.sleep(2)
    return process


def one(name, red, state_, title, load, seconds, record=None):
    process = prepare(red, state_)
    mark = len(saves()[0])
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds + 1), str(ROWS), str(ROWS + 1), str(TABLES)],
                              env=dict(ENV, TOKEN="", FORM="$1"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + line + client.stdout.read()[:600])
        return int(line), sum(cpu(process))

    marks, recorder = [second()], None
    if record:
        recorder = subprocess.Popen(["sudo", PERF, "record", "-q", "-e", "cpu-clock", "-F", "2000", "-g", "--call-graph", "fp", "-p", str(process.pid),
                                     "-o", record, "--", "sleep", str(seconds - 1)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    marks += [second() for _ in range(seconds)]
    client.communicate()
    if recorder:
        recorder.wait()
    steps = list(zip(marks, marks[1:]))
    count, used = marks[-1][0] - marks[0][0], marks[-1][1] - marks[0][1]
    print(f"{name:4} {title:10} {state_:24} {count / seconds:8.0f}/s, {used / seconds:.2f} cores, {used / max(count, 1) * 1e6:6.1f} us; "
          f"us in each second {[round((b[1] - a[1]) / max(b[0] - a[0], 1) * 1e6) for a, b in steps]}; "
          f"holds inside {[round(h[1] - h[0], 2) for h in saves()[0][mark:]]}{'; with the profiler' if record else ''}", flush=True)
    process.kill()
    process.wait()
    return used / max(count, 1) * 1e6


named = dict(PROGRAMS)
for name in [n for n, _ in PROGRAMS]:
    for turn in range(1 if name == "new" else 2):
        for state_ in (STATES if turn == 0 else STATES[::-1]):
            for title, load, seconds in KINDS:
                one(name, named[name], state_, title, load, seconds)
for title, load, seconds in KINDS:
    found = []
    for state_ in STATES:
        cost = one("new", named["new"], state_, title, load, seconds, "/tmp/perf.after")
        found.append(samples("/tmp/perf.after", cost))
        print("  samples:", found[-1][2], flush=True)
    compare(f"{title}: no save against one save", found[0], found[1])
    compare(f"{title}: one save against one save and a restart", found[1], found[2])
shutil.rmtree(WORK, True)
print("END", flush=True)
