"""rights.py CLIENT TURNS name=RED ...: what a login costs one statement in CPU, and where.

A table with 200,000 rows is saved once. Then one-row INSERTs or UPDATEs by key,
1, 16 or 48 connections, without and with a login. The CPU of the server process is
divided by the writes of the same 15 seconds. Both programs in alternating order,
a new server for every case. Loopback, made-up data."""
import json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, WARM = 16100, 1
ROWS, TABLES = 12_500, 16
WORK = os.path.abspath("work")
PERF = os.environ["PERF"]
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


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
    http("/checkpoint", {}, admin)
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


def make_tables():
    admin, who = "", ""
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


import signal, threading

GROUP = "/sys/fs/cgroup/red1071"
KEYS = 1_000_000_000


def log_mb():
    total = 0
    for d, _, fs in os.walk(WORK):
        for f in fs:
            if "wal" in f:
                try:
                    total += os.path.getsize(os.path.join(d, f))
                except OSError:
                    pass
    return total / 1e6


def status(process, key):
    try:
        return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{process.pid}/status") if l.startswith(key))
    except (OSError, StopIteration):
        return 0


def group(limit):
    """A memory limit as a container has it, without swap. None: no limit."""
    subprocess.run(["sudo", "rmdir", GROUP], stderr=subprocess.DEVNULL)
    if limit:
        subprocess.run(["sudo", "sh", "-c", f"echo +memory > /sys/fs/cgroup/cgroup.subtree_control; mkdir {GROUP} && echo {limit} > {GROUP}/memory.max && echo 0 > {GROUP}/memory.swap.max"], check=True)


def events():
    try:
        return dict(l.split() for l in open(GROUP + "/memory.events")) | {"peak_mb": int(open(GROUP + "/memory.peak").read()) // 1_000_000}
    except OSError:
        return {}


def launch(red, limit, empty=False):
    """Start the server on the folder that is there, inside the limit from its first instruction."""
    go = WORK + "/go"
    if os.path.exists(go):
        os.remove(go)
    log = open(WORK + "/log", "ab")
    words = ["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
             "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"]
    process = subprocess.Popen(["sh", "-c", 'while [ ! -e go ]; do sleep .02; done; exec "$@"', "sh", *words], env=ENV, stdout=log, stderr=log, cwd=WORK)
    if limit:
        subprocess.run(["sudo", "sh", "-c", f"echo {process.pid} > {GROUP}/cgroup.procs"], check=True)
    open(go, "w").close()
    began = time.time()
    live = None
    while time.time() - began < 1500:
        if process.poll() is not None:
            return process, live, None, time.time() - began
        try:
            if live is None:
                http("/health/live")
                live = time.time() - began
            if not empty:
                ask("SELECT id FROM t0 WHERE id = 1", "")
            return process, live, time.time() - began, None
        except (OSError, SystemExit, ValueError, KeyError):
            time.sleep(.05)
    process.kill()
    process.wait()
    return process, live, None, time.time() - began


def lines_since(mark, words):
    text = open(WORK + "/log", "rb").read()[mark:].decode(errors="replace")
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:330] for l in text.split("\n")]
    return [l for l in lines if re.search(words, l)]


def tables_now():
    out = []
    for t in range(TABLES):
        row = ask(f"SELECT COUNT(*) AS n, SUM(id) AS i, SUM(amount) AS a FROM t{t}", "")[0]
        out.append([int(float(row[k] or 0)) for k in ("n", "i", "a")])
    return out


class Writers:
    """Eight more connections that insert keys of their own and keep every confirmed one."""

    def __init__(self):
        self.stop, self.sure, self.waits, self.lost = False, [], [], []
        self.threads = [threading.Thread(target=self.one, args=(k,)) for k in range(8)]
        [t.start() for t in self.threads]

    def one(self, k):
        n = 0
        while not self.stop:
            key, table = Writers.next_key(k, n), (k + n) % TABLES
            began = time.time()
            try:
                ok = http("/query", {"query": f"INSERT INTO t{table} (id, grp, amount, note) VALUES ({key}, 1, 0, 'mine')"}).get("ok", True)
            except Exception as error:
                self.lost.append(repr(error)[:120])
                return
            if ok:
                self.sure.append((table, key))
            self.waits.append((began, time.time() - began))
            n += 1

    round = 0

    @classmethod
    def next_key(cls, k, n):
        return KEYS + cls.round * 100_000_000 + k * 10_000_000 + n

    def end(self):
        self.stop = True
        [t.join() for t in self.threads]


def fill(process, target, first, minutes):
    """The mix of H1; past 700 MB more writes, else the decline would take hours. Ends early where the log was cut."""
    began, peak, cuts, windows = time.time(), 0, 0, 0
    while time.time() - began < minutes * 60:
        rate, _, done = window(process, "15,10" if log_mb() < 700 else "50,50", 3, first)
        first += done["all"]
        windows += 1
        now = log_mb()
        if windows % 5 == 0 or now >= target:
            print(f"  FILL {windows * 4:4} s, {rate:6.0f}/s, log {now:5.0f} MB, memory {status(process, 'VmRSS')} MB", flush=True)
        if now < peak * .6:
            cuts += 1
            print(f"  THE LOG WAS CUT from {peak:.0f} to {now:.0f} MB after {windows * 4} s", flush=True)
            target, peak = min(target, max(peak * .85, 50)), now
            if cuts >= 4:
                break
        peak = max(peak, now)
        if now >= target:
            break
    return first


def case(name, red, target, limit, save, minutes):
    title = f"{name} {target} MB{' limit ' + limit if limit else ''}"
    print("CASE", title, flush=True)
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    group(limit)
    process, _, ready, _ = launch(red, limit, True)
    if not ready:
        raise SystemExit("the empty server does not start " + open(WORK + "/log", errors="replace").read()[-1500:])
    result = dict(case=title)
    make_tables()
    try:
        first = fill(process, target, ROWS + 1, minutes)
        quiet = tables_now()
        Writers.round += 1
        extra = Writers()
        client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", "15,10", "48", "1", "60", str(ROWS), str(first), str(TABLES)],
                                  env=dict(ENV, TOKEN="", FORM="$1"), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(4)
        result |= dict(log_mb=round(log_mb()), memory_before_mb=status(process, "VmRSS"), peak_before_mb=status(process, "VmHWM"))
    except (SystemExit, OSError, ValueError) as error:
        print("  THE SERVER FAILED WHILE IT WROTE", str(error)[:600], "exit", process.poll(), events(), flush=True)
        result |= dict(failed_while_writing=True, exit=process.poll(), log_mb=round(log_mb()))
        if process.poll() is None:
            process.kill()
        process.wait()
        extra = client = None
        quiet = None
    if client:
        process.send_signal(signal.SIGKILL)
        process.wait()
        extra.end()
        client.wait()
    files = {f: round(os.path.getsize(os.path.join(WORK, f)) / 1e6) for f in os.listdir(WORK) if os.path.isfile(os.path.join(WORK, f)) and os.path.getsize(os.path.join(WORK, f)) > 1e6}
    print("  KILLED", result, files, flush=True)
    for attempt in (1, 2):
        mark = os.path.getsize(WORK + "/log")
        group(limit)
        process, live, ready, gone = launch(red, limit)
        result |= {f"start{attempt}_s": ready and round(ready, 1), f"live{attempt}_s": live and round(live, 1), f"start{attempt}_peak_mb": status(process, "VmHWM")}
        if limit:
            result[f"start{attempt}_group"] = events()
        if ready:
            break
        result[f"start{attempt}_ended"] = f"exit {process.returncode} after {gone:.0f} s"
        print("  DOES NOT START", result, *open(WORK + "/log", errors="replace").read()[-1500:].split("\n"), sep="\n    ", flush=True)
    print("  START", *lines_since(mark, "memory_budget|storage_tier|replay|recover|WARN|ERROR")[:14], sep="\n    ", flush=True)
    if not ready:
        group(None)
        return result
    if quiet:
        after = tables_now()
        lost = [k for t, k in extra.sure if not ask(f"SELECT id FROM t{t} WHERE id = {k}", "")]
        short = [t for t in range(TABLES) if any(after[t][x] < quiet[t][x] for x in range(3))]
        result |= dict(confirmed_checked=len(extra.sure), confirmed_missing=len(lost), tables_with_less=short)
    if save:
        mark = os.path.getsize(WORK + "/log")
        Writers.round += 1
        extra = Writers()
        time.sleep(3)
        began = time.time()
        try:
            answer = str(http("/checkpoint", {}))[:200]
        except Exception as error:
            answer = repr(error)[:300]
        took = time.time() - began
        time.sleep(1)
        extra.end()
        before = [w for at, w in extra.waits if at + w < began]
        result |= dict(save_s=round(took, 1), longest_write_in_save_s=round(max([w for at, w in extra.waits if at + w >= began] or [0]), 2),
                       longest_write_before_s=round(max(before or [0]), 2), log_after_save_mb=round(log_mb()), failed_writes=extra.lost[:2])
        print("  SAVE", answer, *lines_since(mark, "held writers|copied ahead|republishes")[-6:], sep="\n    ", flush=True)
    process.kill()
    process.wait()
    group(None)
    print("  RESULT", json.dumps(result), flush=True)
    return result


PLANS = {"1300": (1300, None, True, 20), "480-2G": (480, "2G", False, 15), "200-1G": (200, "1G", False, 15), "950-4G": (950, "4G", False, 20), "300": (300, None, False, 8), "700": (700, None, True, 12), "2000": (2000, None, False, 25), "2000-2G": (2000, "2G", False, 25)}
results = []
for turn, plan in enumerate(os.environ["CASES"].split()):
    target, limit, save, minutes = PLANS[plan]
    for name, red in (PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]):
        try:
            results.append(case(name, red, target, limit, save, minutes))
        except SystemExit as error:
            print("CASE FAILED", name, plan, str(error)[:1500], flush=True)
            results.append(dict(case=f"{name} {plan}", failed=str(error)[:200]))
            subprocess.run(["pkill", "-9", "-f", "a.rdb"])
print("SUMMARY")
for r in results:
    print(json.dumps(r))
print("END", flush=True)
