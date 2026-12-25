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
# Every hold of the writers, not only the long ones. The same for all programs.
ENV["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug,reddb_server::storage::unified::store::checkpoint_slices=debug"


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
                p50_us=done["p50_us"], p99_us=done["p99_us"], p999_us=done["p999_us"], longest_us=done["longest_us"], random_us=done["random_us"], switches=round((after[2] - before[2]) / count, 2)), done["all"]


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


def saves(since):
    """Every hold of the writers since line `since` of the log: the saves, and the slices of the joined head."""
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]
    held, cuts, slices, sliced_ms, sliced_max, rows, listed, ended = [], [], 0, 0, 0.0, 0, 0, 0
    for line in lines[since:]:
        if "checkpoint held writers" in line and (m := re.search(r"held_ms=(\d+)", line)):
            held.append(int(m.group(1)))
        elif "checkpoint wrote its pages while writers ran" in line and (m := re.search(r"cut_ms=(\d+)", line)):
            # The writers wait a second time, while the log is cut.
            cuts.append(int(m.group(1)))
        elif "a delta went into its base in slices" in line:
            at = dict(re.findall(r"(\w+)=([\d.]+)", line))
            slices += int(at.get("slices") or at["pieces"])
            rows += int(at["rows"])
            listed += float(at["list_held_ms"])
            ended += float(at["end_held_ms"])
            sliced_ms += float(at["held_total_ms"])
            sliced_max = max(sliced_max, float(at["held_max_ms"]))
    return len(lines), dict(saves=len(held), held_ms=sum(held), over_50=sum(h > 50 for h in held), longest_ms=max(held, default=0), cuts=len(cuts), cuts_ms=sum(cuts), cuts_longest_ms=max(cuts, default=0),
                            slices=slices, slices_ms=round(sliced_ms), list_ms=round(listed), end_ms=round(ended), slices_longest_ms=round(sliced_max, 1), rows=rows, us_per_row=round(sliced_ms * 1000 / max(rows, 1), 2), all_ms=round(sum(held) + sum(cuts) + sliced_ms))


def why(since):
    """For each kind of save: how many, how many released, and what stood in the way of the others."""
    kinds, begun = {}, {}
    for line in [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")][since:]:
        at = dict(re.findall(r"(\w+)=(\S+)", line))
        if "WHY save begins" in line:
            key = f"volume {at['is_volume_delta']}, writer's own {at['owned']}, thread {at['thread']}"
            begun[key] = begun.get(key, 0) + 1
        elif "WHY early release" in line:
            reasons = ["released"] if at["released"] == "true" else (
                ["not asked"] * (at["asked"] != "true") + ["log not cut"] * (at["whole_log"] != "true")
                + ["left out for a reader"] * (at["deferred_tables"] != "0") + ["open rows"] * (at["open_tables"] != "0"))
            key = " + ".join(reasons) or "a base is busy"
            kinds.setdefault(key, []).append((int(at["open_tables"]), int(at["open_rows_max"])))
    lines = [re.sub(r"\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]
    totals = [[dict(re.findall(r"(trigger_\w+|wal_truncation_ms_last|publication_ms_last|collections_ms_last)=(\d+)", l)) for l in part if "off-lock volume delta checkpoint completed" in l]
              for part in (lines[:since], lines[since:])]
    if totals[1]:
        before = totals[0][-1] if totals[0] else {}
        print("WHY   triggers", {k: int(v) - int(before.get(k, 0)) for k, v in totals[1][-1].items() if k.startswith("trigger_")},
              "median ms", {k: statistics.median(int(t[k]) for t in totals[1]) for k in totals[1][-1] if k.endswith("_last")}, flush=True)
    for key, n in sorted(begun.items(), key=lambda x: -x[1]):
        print(f"WHY   {n:4} saves begun: {key}", flush=True)
    for key, found in sorted(kinds.items(), key=lambda x: -len(x[1])):
        print(f"WHY   {len(found):4} saves: {key}; tables with open rows {statistics.median(f[0] for f in found):.0f}, at most {max(f[1] for f in found)} in one", flush=True)


def size(process):
    files = {f: round(os.path.getsize(os.path.join(d, f)) / 1e6) for d, _, fs in os.walk(WORK) for f in fs if os.path.getsize(os.path.join(d, f)) > 2e6}
    rss = next(int(l.split()[1]) // 1024 for l in open(f"/proc/{process.pid}/status") if l.startswith("VmRSS"))
    return f"memory {rss} MB, files {files}"


found, programs = {}, dict(PROGRAMS)
STEPS = [("load, not measured", "0,100"), ("mix", "15,10"), ("mix, 45 s", "15,10"), ("UPDATE", "100,0"), ("INSERT", "0,100"),
         ("mix after both", "15,10"), ("mix after a restart", "15,10"), ("UPDATE after a restart", "100,0")]
SECONDS = {"load, not measured": 40, "mix, 45 s": 45, "UPDATE": 30, "INSERT": 30}
names = list(programs)
for turn, name in enumerate(names):
    red = programs[name]
    shutil.rmtree(WORK, True)
    print("PROGRAM", turn, name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip()[:200], flush=True)
    process, token = begin(red, "no login", "")
    first = ROWS + 1
    read = saves(0)[0]
    for step, load in STEPS:
        if "of rest" in step:
            time.sleep(60)
        if step == "mix after a restart":
            began = time.time()
            process = again(red, process)
            read = saves(0)[0]
            print("  started again in", round(time.time() - began, 1), "s", flush=True)
        result, all_ = run(process, token, load, 48, SECONDS.get(step, 20), first, form="$1")
        first += all_
        with open(WORK + "/log", "a") as marks:
            marks.write(f"AFTER {step}\n")
        print("WHY", step, flush=True)
        why(read)
        read, text = saves(read)
        result["saves"] = text
        result["held_share"] = round(text["all_ms"] / 10 / SECONDS.get(step, 20), 1)
        if "load" in step:
            began = time.time()
            http("/checkpoint", {}, "")
            took = round(time.time() - began, 1)
            rows = [http("/query", {"query": f"SELECT COUNT(*) AS n FROM t{table}"})["result"]["records"][0]["values"] for table in range(TABLES)]
            print("  CHECKPOINT after the load in", took, "s, rows of the tables", rows, flush=True)
            read = saves(0)[0]
        found.setdefault((step, name), []).append(result)
        print("CASE", turn, name, step, json.dumps(result), size(process), flush=True)
    log = [re.sub(r"\x1b\[[0-9;]*m", "", l).strip()[:260] for l in open(WORK + "/log", errors="replace") if not l.startswith("FENCE ")]
    print("LOG", len(log), *[l for l in log if " WARN " in l or " ERROR " in l or "checkpoint" in l][-60:], sep="\n  ", flush=True)
    process.kill()
    process.wait()
    os.makedirs("whole", exist_ok=True)
    shutil.copy(WORK + "/log", f"whole/{turn}-{name}.log")
print("SUMMARY: statements/s and CPU us for each statement; 3 cores, 48 connections, 16 tables, no login")
for step, _ in STEPS:
    for name in names:
        rs = found[step, name]
        print(f"{step:28} {name:8} " + "  ".join(f"{r['per_s']:6}/s {r['cpu_us']:6} us 99% {r['p99_us']} 99.9% {r['p999_us']} longest {r['longest_us']} random {r['random_us']} held {r['held_share']}% {r['saves']}" for r in rs), flush=True)
print("END", flush=True)
