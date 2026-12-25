"""write.py RED CLIENT ROUNDS: what one write costs the whole server in CPU, and where.

A table with 200,000 rows is saved once. Then one-row INSERTs or UPDATEs by key,
1 or 16 connections, without and with a login. The CPU of the server process is
divided by the writes of the same seconds; the samples of `perf` say where it
went: first 12 seconds for the CPU, then 10 seconds with `perf`. Every case starts a new server. Loopback, made-up data."""
import collections, gzip, json, os, secrets, shutil, subprocess, sys, threading, time, urllib.request

RED, CLIENT = map(os.path.abspath, sys.argv[1:3])
PORT, ROWS, WARM, PLAIN, TRACED = 16100, 200_000, 3, 12, 10
WORK = os.path.abspath("work")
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


def start(login):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log, env, word = open(WORK + "/log", "ab"), dict(ENV, REDDB_RUNTIME_RESULT_CACHE_ENABLED="false"), secrets.token_urlsafe(18)
    if login:
        env |= dict(REDDB_AUTH="true", REDDB_REQUIRE_AUTH="true", REDDB_VAULT="true", REDDB_BOOTSTRAP_PRESET="simple",
                    REDDB_BOOTSTRAP_CERT_OUT=WORK + "/cert.pem", REDDB_USERNAME="admin", REDDB_PASSWORD=word)
    process = subprocess.Popen(["taskset", "-c", "0-2", RED, "server", f"--path={WORK}/a.rdb", *([] if login else ["--no-auth"]),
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


def stacks(process, data):
    """Every sample as thread;outer;...;inner, with the inlined functions."""
    maps = [l.split() for l in open(f"/proc/{process.pid}/maps")]
    base = min(int(m[0].split("-")[0], 16) for m in maps if m[-1] == RED)
    text = subprocess.run(["sudo", "perf", "script", "-i", data, "--no-inline", "-F", "comm,tid,ip,sym,dso"],
                          capture_output=True, text=True, errors="replace").stdout
    samples, now = [], None
    for line in text.splitlines():
        if not line.strip():
            now = None
        elif now is None:
            now = (line.rsplit(None, 1)[0].strip().rstrip("0123456789").rstrip("-_:# "), [])
            samples.append(now)
        else:
            address, rest = line.strip().split(" ", 1)
            name, _, where = rest.rpartition(" (")
            now[1].append((int(address, 16), name, where.rstrip(")")))
    wanted = sorted({a - base - (k > 0) for _, frames in samples for k, (a, _, w) in enumerate(frames) if w == RED})
    answer = subprocess.run([shutil.which("llvm-symbolizer") or "llvm-symbolizer-18", f"--obj={RED}", "--inlines", "--demangle"],
                            input="".join(f"{a:#x}\n" for a in wanted), capture_output=True, text=True).stdout
    names = {}
    for a, block in zip(wanted, answer.split("\n\n")):
        names[a] = [n for n in block.strip("\n").split("\n")[0::2] if n and n != "??"]
    counts = collections.Counter()
    for thread, frames in samples:
        found = []
        for k, (a, name, where) in enumerate(frames):
            inner = names.get(a - base - (k > 0)) if where == RED else None
            found += inner or [name if where == RED or "kernel" in where else f"{name} [{os.path.basename(where)}]"]
        counts[";".join([thread] + found[::-1])] += 1
    return counts


def case(turn, login, kind, connections):
    name = f"{kind}-{connections}{'-login' if login else ''}"
    process, admin, token = start(login)
    ask("CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", admin)
    for first in range(1, ROWS + 1, 500):
        ask("INSERT INTO t (id, grp, amount, note) VALUES " + ",".join(
            f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)), admin)
    http("/checkpoint", {}, admin)
    time.sleep(3)
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM),
                               str(PLAIN + TRACED + 3), str(ROWS), str(ROWS + 1)], env=dict(ENV, TOKEN=token), stdout=subprocess.PIPE, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + open(WORK + "/log", errors="replace").read()[-1000:])
        return int(line), cpu(process), switches(process), disk(process)

    before = second()
    after = [second() for _ in range(PLAIN)][-1]
    subprocess.run(["sudo", "taskset", "-c", "3", "perf", "record", "-q", "-B", "-e", "cpu-clock", "-F", "999", "-g", "-p",
                    str(process.pid), "-o", "perf.data", "--", "sleep", str(TRACED)], stderr=subprocess.DEVNULL)
    if client.poll() is not None:
        raise SystemExit("the client ended before perf")
    done = json.loads([l for l in client.stdout][-1])
    if client.wait():
        raise SystemExit("the client failed")
    writes = after[0] - before[0]
    counts = stacks(process, "perf.data")
    total = sum(counts.values())
    row = ask("SELECT COUNT(*) AS n, SUM(amount) AS s FROM t", admin)[0]
    want = (ROWS + done["all"], 0) if kind == "insert" else (ROWS, done["all"])
    if (row["n"], int(row["s"])) != want:
        raise SystemExit(f"WRONG {row} instead of {want}")
    user, system = (b - a for a, b in zip(before[1], after[1]))
    result = dict(case=name, turn=turn, writes=writes, per_s=round(writes / PLAIN), cpu_us=round((user + system) / writes * 1e6, 1), system_us=round(system / writes * 1e6, 1), p50_us=done["p50_us"], p99_us=done["p99_us"],
                  samples=total, switches=round((after[2] - before[2]) / writes, 2),
                  written=round((after[3]["write_bytes"] - before[3]["write_bytes"]) / writes))
    print("CASE", json.dumps(result), flush=True)
    with gzip.open(f"stacks-{turn}-{name}.txt.gz", "wt") as out:
        out.write(json.dumps(result) + "\n" + "".join(f"{n} {s}\n" for s, n in counts.most_common()))
    process.kill()
    process.wait()


subprocess.run("sudo sysctl -qw kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0", shell=True, check=True)
cases = [(login, kind, n) for login in (False, True) for kind in ("insert", "update") for n in (1, 16)]
for turn in range(int(sys.argv[3])):
    for which in cases if turn % 2 == 0 else cases[::-1]:
        case(turn, *which)
print("END", flush=True)
