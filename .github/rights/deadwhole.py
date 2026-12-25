"""tenths.py CLIENT 1 name=RED ...: the mix of H1 (75% reads, 15% UPDATE, 10% INSERT, 48 connections, 16 tables of 12,500 rows)
before a checkpoint, after one, and after one and a restart. Counts statements every 10 ms and puts each
piece where it belongs: writers held by a save, a save beside them, just after a hold, or none of it.
IMAGE=<image> runs the server in a container (MEMORY_MB, default 2048), SERVER_CPUS, CLIENT_CPUS, TURNS (default 2).
Makes and removes only ./work and one container tenths-<pid>. Ports 16100 to 16102 on loopback. No root."""
import json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
SERVER_CPUS, CLIENT_CPUS = os.environ.get("SERVER_CPUS", "0-2"), os.environ.get("CLIENT_CPUS", "3")
IMAGE, MEMORY = os.environ.get("IMAGE", ""), os.environ.get("MEMORY_MB", "2048")
NAME, LABEL = f"tenths-{os.getpid()}", os.environ.get("LABEL", "reddb.bench=tenths")


class Boxed:
    """The server in a container; the same few methods as a process."""

    def __init__(self, red, args):
        subprocess.run(["docker", "rm", "-f", NAME], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["docker", "run", "-d", "--pull=never", "--name", NAME, "--label", LABEL, "--network", "host", "--cpuset-cpus", SERVER_CPUS,
                        f"--memory={MEMORY}m", f"--memory-swap={MEMORY}m", "--ulimit", "nofile=65536:65536", "--user", f"{os.getuid()}:{os.getgid()}",
                        "-e", "RUST_LOG=" + ENV["RUST_LOG"], "-v", f"{WORK}:{WORK}", "-v", f"{os.path.abspath(red)}:/red:ro", "-w", WORK, "--entrypoint", "sh", IMAGE,
                        "-c", f'exec /red "$@" >> {WORK}/log 2>&1', "red", *args], check=True, stdout=subprocess.DEVNULL)
        self.pid = int(self.look("{{.State.Pid}}"))

    def look(self, what):
        return subprocess.run(["docker", "inspect", "-f", what, NAME], check=True, capture_output=True, text=True).stdout.strip()

    def poll(self):
        return None if self.look("{{.State.Running}}") == "true" else 1

    def terminate(self):
        subprocess.run(["docker", "stop", "-t", "180", NAME], check=True, stdout=subprocess.DEVNULL)

    def kill(self):
        subprocess.run(["docker", "rm", "-f", NAME], stdout=subprocess.DEVNULL)

    def wait(self, seconds=0):
        pass


def launch(red, args, env, log):
    if IMAGE:
        return Boxed(red, args)
    return subprocess.Popen(["taskset", "-c", SERVER_CPUS, os.path.abspath(red), *args], env=env, stdout=log, stderr=log, cwd=WORK)
PORT, WARM = 16100, 1
ROWS, TABLES = 12_500, 16
WORK = os.path.abspath("work")
PERF = os.environ.get("PERF", "")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | dict(RUST_LOG="info,reddb_server::storage::unified::store::impl_pages=debug,reddb_server::runtime::mvcc_maintenance=debug,reddb::checkpoint=debug")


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
    process = launch(red, ["server", f"--path={WORK}/a.rdb", *([] if login else ["--no-auth"]), "--http-bind", f"127.0.0.1:{PORT}",
                           "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env, log)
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
    http("/checkpoint", {}, admin)
    time.sleep(2)
    for line in open(WORK + "/log", errors="replace"):
        if "storage_tier" in line:
            print("DISK", re.sub(r"\x1b\[[0-9;]*m", "", line).strip()[:400], flush=True)
    return process, admin if who == "administrator" else token


def run(process, token, kind, connections, seconds, first, profile=None, form=""):
    client = subprocess.Popen(["taskset", "-c", CLIENT_CPUS, CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM),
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
    text = subprocess.run(["sudo", PERF, "script", "-i", path, "-F", "comm,ip,sym"], capture_output=True, text=True, errors="replace").stdout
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
    process = launch(red, ["server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                           "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], ENV, log)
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
    client = subprocess.Popen(["taskset", "-c", CLIENT_CPUS, CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds + 1), str(ROWS), str(first), str(TABLES)],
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
    text = subprocess.Popen(["sudo", PERF, "script", "-i", path, "-F", "comm,tid,time,event,trace,ip,sym", "--ns"],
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
    client = subprocess.Popen(["taskset", "-c", CLIENT_CPUS, CLIENT, f"127.0.0.1:{PORT + 2}", load, "48", str(WARM), str(seconds), str(ROWS), str(first), str(TABLES)],
                              env=dict(ENV, TOKEN="", FORM="$1", TICKS=WORK + "/ticks"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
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
    return done, before, numbers(), (ended - began) / (seconds + WARM), ticks(WORK + "/ticks"), tids


def spent(process):
    """MB read and written, and writes and flushes, of all whole disks of the machine."""
    out = [0, 0, 0, 0]
    for x in open("/proc/diskstats"):
        x = x.split()
        if os.path.exists(f"/sys/block/{x[2]}") and not x[2].startswith(("loop", "dm-", "md", "zram", "ram")):
            for i, value in enumerate((int(x[5]) * 512 / 1e6, int(x[9]) * 512 / 1e6, int(x[7]), int(x[18]) if len(x) > 18 else 0)):
                out[i] += value
    return out


def reasons(begin, end):
    """The counters start again at 0 with the server: count the steps between two lines."""
    before, out = {}, collections.Counter()
    for x in re.sub(r"\x1b\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read()).splitlines():
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)Z", x)
        if m and "auto-tuning plan resolved" in x:
            before = {}
        if m and "off-lock volume delta checkpoint completed" in x:
            t = timegm(time.strptime(m[1], "%Y-%m-%dT%H:%M:%S")) + float(m[2])
            now = {k: int(v) for k, v in re.findall(r"(trigger_\w+)=(\d+)\b", x)}
            if begin <= t <= end:
                out.update({k: v - before.get(k, 0) for k, v in now.items()})
            before = now
    print("  what began the saves:", {k: v for k, v in out.items() if v}, flush=True)


def part(process, title, seconds, first):
    earlier = spent(process)
    done, a, b, cores, rows, tids = mix(process, "15,10", seconds, first)
    holds, whole, _ = saves()
    show(title, rows[100:], holds, whole, a, b, cores)
    reasons(rows[100][0], rows[-1][1])
    r, w, n, f = (b - a for a, b in zip(earlier, spent(process)))
    print(f"  half {done['p50_us']} us, 99% {done['p99_us']} us; all disks: read {r:.0f} MB, written {w:.0f} MB in {n} writes, {f} flushes; {size(process)}", flush=True)
    return first + done["all"]


KINDS = {0: "free", 1: "leaf", 2: "interior", 3: "overflow", 5: "free-list trunk", 6: "header", 11: "meta", 12: "vault"}


def pages(path):
    """Every page of a closed file: what it holds, and whether the free list has it."""
    import struct
    size_, data = 16384, open(path, "rb")
    count = os.path.getsize(path) // size_
    head = data.read(size_)
    known, first_trunk = struct.unpack_from("<II", head, 32 + 12)
    kind, free, trunk, trunks = {}, set(), first_trunk, 0
    data.seek(0)
    text = re.compile(rb"[0-9a-f]{60}")
    for number in range(count):
        page = data.read(size_)
        name = KINDS.get(page[0], f"type {page[0]}")
        if not any(page[:64]):
            name = "zeroes"
        elif page[0] == 1:
            name = "leaf with rows" if text.search(page) else "leaf of an index"
        elif page[0] == 11:
            name = "proof" if page[32:36] == b"RDPP" else "other meta"
        kind[number] = name
    while trunk and trunk not in free and trunks < 100000:
        data.seek(trunk * size_)
        page = data.read(size_)
        if page[0] != 5:
            print("   the free list ends at a page that is no trunk", trunk, page[0])
            break
        following, n = struct.unpack_from("<II", page, 32)
        free.add(trunk)
        free.update(struct.unpack_from(f"<{n}I", page, 40))
        trunk, trunks = following, trunks + 1
    held = collections.Counter(k for n, k in kind.items() if n not in free)
    spare = collections.Counter(k for n, k in kind.items() if n in free)
    print(f"   {count} pages in the file, {known} by the header, {len(free)} in the free list ({trunks} trunks), highest page not free {max(n for n in kind if n not in free)}")
    print("   not in the free list:", dict(held.most_common()))
    print("   in the free list, by what they held last:", dict(spare.most_common()), flush=True)


def look(process, red, title):
    """An orderly stop, the file as it is, and a start again."""
    process.terminate()
    process.wait(120)
    print(title, {f: os.path.getsize(f"{WORK}/{f}") // 1000000 for f in os.listdir(WORK) if f.startswith("a.rdb") and os.path.isfile(f"{WORK}/{f}")}, "MB")
    pages(WORK + "/a.rdb")
    copy = WORK + ".copy"
    shutil.rmtree(copy, True)
    shutil.copytree(WORK, copy)
    out = subprocess.run([os.path.abspath(red), "scrub-paged", "--source", copy + "/a.rdb"], capture_output=True, text=True)
    print("   scrub:", (out.stdout + out.stderr).strip()[:500], flush=True)
    shutil.rmtree(copy, True)
    log = open(WORK + "/log", "ab")
    process = launch(red, ["server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                           "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], ENV, log)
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


def field(line, name):
    found = re.search(rf"\b{name}=(\S+)", line)
    return found[1] if found else "?"


SEEN_LINES = 0


def why(title):
    """What the removals before the saves of this part did, and where the holds spent their time."""
    global SEEN_LINES
    lines = re.sub(r"\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read()).splitlines()
    mine, SEEN_LINES = lines[SEEN_LINES:], len(lines)
    for stopped in ("false", "true"):
        found = [l for l in mine if "dead versions removed before the checkpoint" in l and field(l, "writers_stopped") == stopped]
        ms = [int(field(l, "elapsed_ms")) for l in found]
        print(f"   removals {'while the writers wait' if stopped == 'true' else 'beside the writers'}: {len(found)}, versions {sum(int(field(l, 'removed')) for l in found)}, "
              f"ms together {sum(ms)}, longest {max(ms or [0])}")
    held = [{k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", l)} for l in mine if "checkpoint held writers" in l]
    names = [k for k in (held[0] if held else {}) if k.endswith("_ms")]
    print("   ms of all holds:", {k: sum(h.get(k, 0) for h in held) for k in names})
    whole = [l for l in mine if "republishes a whole collection" in l or "copies a collection" in l]
    print("   tables copied whole:", len(whole), collections.Counter((re.findall(r'reason="?([^"=]*?)"?(?: \w+=|$)', l) or ["?"])[0] for l in whole).most_common(6))
    if whole:
        print("   for example:", whole[0][:400])
    print("   the three longest:", sorted(held, key=lambda h: -h["held_ms"])[:3])
    print("   warnings:", collections.Counter(re.sub(r"[0-9.]+", "#", l[28:])[:140] for l in mine if " WARN " in l or " ERROR " in l).most_common(4), flush=True)


def free_pages():
    """Pages in the file and in the free list, read beside the server: right to a save."""
    import struct
    try:
        with open(WORK + "/a.rdb", "rb") as data:
            count = os.path.getsize(WORK + "/a.rdb") // 16384
            trunk, seen, free = struct.unpack_from("<II", data.read(16384), 44)[1], set(), 0
            while trunk and trunk not in seen and trunk < count and len(seen) < 100000:
                seen.add(trunk)
                data.seek(trunk * 16384)
                page = data.read(16384)
                if page[0] != 5:
                    return f"{count} pages, at least {free} free"
                trunk, n = struct.unpack_from("<II", page, 32)
                free += n + 1
            return f"{count} pages, {free} free"
    except (OSError, struct.error) as error:
        return repr(error)


def gone(process):
    """Why the server is not there any more."""
    print("SERVER STATE:", subprocess.run(["docker", "inspect", "-f", "running={{.State.Running}} exit={{.State.ExitCode}} OOMKilled={{.State.OOMKilled}} error={{.State.Error}} started={{.State.StartedAt}} finished={{.State.FinishedAt}}", NAME],
                                           capture_output=True, text=True).stdout.strip())
    print("KERNEL:", subprocess.run("sudo dmesg | grep -i -E 'oom|killed process|out of memory' | tail -5", shell=True, capture_output=True, text=True).stdout.strip())
    lines = re.sub(r"\x1b\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read()).splitlines()
    print("LAST LINES OF THE SERVER:", *[l[:300] for l in lines if "phase" not in l][-25:], sep="\n   ", flush=True)


def memory():
    out = {}
    for line in str(http("/metrics")).split("\n"):
        if re.match(r"reddb_\w*(memory|resident|bytes)\w*(\{|\s)", line) and "bucket" not in line:
            name, value = line.rsplit(" ", 1)
            if float(value) > 2e7:
                out[name.replace("reddb_", "")] = round(float(value) / 1e6)
    return dict(sorted(out.items(), key=lambda x: -x[1])[:14])


def measure(name, red):
    global SEEN_LINES
    SEEN_LINES = 0
    """200,000 rows. Five minutes of UPDATEs only, then the mix of H1 for two."""
    global WORK
    WORK = os.path.abspath("work")
    process, _ = begin(red, "no login", "")
    print("PROGRAM", name, size(process), flush=True)
    first = ROWS + 1

    def part_(title, load):
        nonlocal first
        before, held = spent(process), len(saves()[0])
        done = mix(process, load, 60, first)[0]
        first += done["all"]
        r, w, n, f = (y - x for x, y in zip(before, spent(process)))
        holds = [round((e - b) * 1000) for b, e, _ in saves()[0][held:]]
        print(f"{name} {title}: {done['all'] / 60:.0f} statements/s, 99% {done['p99_us']} us; {len(holds)} saves held {sum(holds) / 600:.0f}% of the time, "
              f"longest {max(holds or [0])} ms; disks wrote {w:.0f} MB; {size(process)}", flush=True)
        why(title)
        print("   file:", free_pages(), flush=True)

    for minute in range(5):
        part_(f"UPDATE minute {minute + 1}", "100,0")
    process = look(process, red, f"{name} after 5 minutes of UPDATEs:")
    part_("UPDATE after a restart", "100,0")
    for minute in range(2):
        part_(f"mix minute {minute + 1}", "15,10")
    rows = [int(list(ask(f"SELECT COUNT(*) AS n FROM t{t} WHERE id <= {ROWS}", "")[0].values())[0]) for t in range(TABLES)]
    print("rows as at the start:", set(rows) == {ROWS}, flush=True)
    process.kill()
    process.wait()
    shutil.rmtree(WORK, True)


try:
    for turn in range(int(os.environ.get("TURNS", "2"))):
        for name, red in PROGRAMS:
            try:
                measure(name, red)
            except BaseException as error:
                print("CASE FAILED", name, repr(error)[:300], flush=True)
                gone(None)
                subprocess.run(["docker", "rm", "-f", NAME], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print("END", flush=True)
finally:
    if IMAGE:
        subprocess.run(["docker", "rm", "-f", NAME], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
