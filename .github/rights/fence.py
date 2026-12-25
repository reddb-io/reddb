"""rights.py CLIENT TURNS name=RED ...: what a login costs one statement in CPU, and where.

A table with 200,000 rows is saved once. Then one-row INSERTs or UPDATEs by key,
1, 16 or 48 connections, without and with a login. The CPU of the server process is
divided by the writes of the same 15 seconds. Both programs in alternating order,
a new server for every case. Loopback, made-up data."""
import json, os, re, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, ROWS, WARM, TABLES = 16100, 12_500, 3, 16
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
    after = [second() for _ in range(seconds)][-1]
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


# reads by key only | one other read before the load | the same with the answer cache off from the start
ARMS, LOADS = ["by key", "SHOW CONFIG", "one other read", "cache off"], ["15,10", "0,100", "100,0"]
found = {}
red = PROGRAMS[0][1]
for turn in range(int(sys.argv[2])):
    for arm in ARMS if turn % 2 == 0 else ARMS[::-1]:
        shutil.rmtree(WORK, True)
        if arm == "cache off":
            real = start
            def start(red, login, cache):
                made = real(red, login, cache)
                ask("SET CONFIG runtime.result_cache.enabled = false", made[1])
                return made
            process, token = begin(red, "no login", "")
            start = real
        else:
            process, token = begin(red, "no login", "")
        if arm == "SHOW CONFIG":
            print("SHOW", ask("SHOW CONFIG durability", token), ask("SHOW CONFIG runtime.result_cache", token), flush=True)
        elif arm != "by key":
            print("READ", arm, ask("SELECT COUNT(*) AS n, SUM(amount) AS s FROM t0", token), flush=True)
        first = ROWS + 1
        for load in LOADS if turn % 2 == 0 else LOADS[::-1]:
            before = fence()
            result, all_ = run(process, token, load, 48, 12, first, form="$1")
            after = fence()
            first += all_
            result |= dict(one_table=after[0] - before[0], whole_store=after[1] - before[1])
            found.setdefault((load, arm), []).append(result)
            print("CASE", turn, arm, load, json.dumps(result), flush=True)
        total = [int(float(ask(f"SELECT COUNT(*) AS n FROM t{k}", token)[0]["n"])) for k in range(TABLES)]
        print("ROWS", arm, sum(total), "of", first - ROWS - 1 + ROWS * TABLES, "at most", flush=True)
        process.kill()
        process.wait()
print("SUMMARY: medians; UPDATEs,INSERTs in 100 statements, the rest reads by key, $1, no login, 48 connections, 16 tables, 3 cores")
for (load, arm), rs in sorted(found.items()):
    middle = lambda k: statistics.median(r[k] for r in rs)
    print(f"{load:6} {arm:15} {middle('per_s'):8.0f}/s ({', '.join(str(r['per_s']) for r in rs)}), {middle('cpu_us'):6.1f} us, locks of one table {middle('one_table'):.0f}, of the whole store {middle('whole_store'):.0f}, "
          f"50% {[statistics.median(r['p50_us'][k] for r in rs) for k in range(3)]}, 99% {[statistics.median(r['p99_us'][k] for r in rs) for k in range(3)]}")
print("END", flush=True)
