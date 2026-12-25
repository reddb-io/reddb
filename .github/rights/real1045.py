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


def state(process):
    log = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(WORK) for f in fs if "wal" in f) / 1e6
    status = dict(l.split(":", 1) for l in open(f"/proc/{process.pid}/status") if ":" in l)
    return log, int(status["VmRSS"].split()[0]) // 1024


def metrics(title):
    text = http("/metrics")
    lines = [l for l in str(text).split("\n") if l and l[0] != "#" and re.search("delta|overlay|version|index|dirty|memory|history|wal|resident|checkpoint", l) and not l.endswith(" 0")]
    print("METRICS", title, *lines[:90], sep="\n    ", flush=True)


def begin_mixed(red):
    shutil.rmtree(WORK, True)
    return begin(red, "no login", "")[0]


def long_run(name, red, turn_, checkpoint_first):
    """The same mix until the log has 2.1 GB."""
    process = begin_mixed(red)
    first, statements, seconds, buckets, total_at = ROWS + 1, 0, 0, {}, {}
    if checkpoint_first:
        for load in ("100,0", "100,0", "0,100", "0,100", "15,10", "15,10"):
            _, _, done = window(process, load, 6, first)
            first += done["all"]
        print("BEFORE THE CHECKPOINT", name, state(process), flush=True)
        http("/checkpoint", {})
        time.sleep(2)
        print("AFTER IT", name, state(process), flush=True)
    for number in range(100):
        rate, cost, done = window(process, "15,10", 3, first)
        first += done["all"]
        statements += done["all"]
        seconds += 4
        log, rss = state(process)
        buckets.setdefault(int(log // 100), []).append((rate, cost, done["p99_us"][0]))
        print(f"WINDOW {turn_} {name}{' checkpoint first' if checkpoint_first else ''} {number:2} {rate:6.0f}/s {cost:6.1f} us, 99% {done['p99_us']}, {statements / 1e6:.2f} M statements, "
              f"for each table {statements * .1 / TABLES:.0f} new rows and {statements * .15 / TABLES:.0f} UPDATEs; log {log:.0f} MB, memory {rss} MB", flush=True)
        if seconds == 180:
            total_at = statements
        if number in (3, 40):
            metrics(f"{name} window {number}")
        if log > 2100 or (checkpoint_first and log > 1500):
            break
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:240] for l in open(WORK + "/log", errors="replace")]
    print("LOG", len(lines), *[l for l in lines if " WARN " in l or " ERROR " in l or "checkpoint" in l or "seal" in l][-10:], sep="\n  ", flush=True)
    process.kill()
    process.wait()
    return {k: (statistics.mean(x[0] for x in v), statistics.mean(x[1] for x in v), max(x[2] for x in v)) for k, v in buckets.items()}, total_at


programs, results = dict(PROGRAMS), []
names = list(programs)
if os.environ["ORDER"] == "1":
    names = names[::-1]
for turn_, name in enumerate(names + names[::-1]):
    results.append((name, False, *long_run(name, programs[name], turn_, False)))
for name in names:
    results.append((name, True, *long_run(name, programs[name], 9, True)))
print("SUMMARY: statements/s (CPU us for each) by size of the log; mix of 75% reads, 15% UPDATE, 10% INSERT, 3 cores, 48 connections")
print("log MB   " + "".join(f"{name + (' ckpt' if c else ''):>18}" for name, c, _, _ in results))
for bucket in range(22):
    print(f"{bucket * 100:5}    " + "".join(f"{r[bucket][0]:9.0f} ({r[bucket][1]:5.1f}) " if bucket in r else f"{'-':>18}" for _, _, r, _ in results))
print("statements in 180 s: " + ", ".join(f"{name}{' ckpt' if c else ''} {n}" for name, c, _, n in results))
print("END", flush=True)
