"""pairs.py CLIENT TURNS old=RED new=RED: what one write costs the whole server in CPU.

A table with 200,000 rows is saved once. Then one-row INSERTs or UPDATEs by key,
1, 16 or 48 connections, without and with a login. The CPU of the server process is
divided by the writes of the same 15 seconds. Both programs in alternating order,
a new server for every case. Loopback, made-up data."""
import json, os, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, ROWS, WARM, PLAIN = 16100, 200_000, 3, 15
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


def start(red, login):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log, env, word = open(WORK + "/log", "ab"), dict(ENV, REDDB_RUNTIME_RESULT_CACHE_ENABLED="false"), secrets.token_urlsafe(18)
    if login:
        env |= dict(REDDB_AUTH="true", REDDB_REQUIRE_AUTH="true", REDDB_VAULT="true", REDDB_BOOTSTRAP_PRESET="simple",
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


def case(program, red, turn, login, kind, connections):
    name = f"{kind}-{connections}{'-login' if login else ''}"
    process, admin, token = start(red, login)
    ask("CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)", admin)
    for first in range(1, ROWS + 1, 500):
        ask("INSERT INTO t (id, grp, amount, note) VALUES " + ",".join(
            f"({i}, {i % 100}, 0, '{secrets.token_hex(100)}')" for i in range(first, first + 500)), admin)
    http("/checkpoint", {}, admin)
    time.sleep(3)
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM),
                               str(PLAIN + 1), str(ROWS), str(ROWS + 1)], env=dict(ENV, TOKEN=token), stdout=subprocess.PIPE, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + open(WORK + "/log", errors="replace").read()[-1000:])
        return int(line), cpu(process), switches(process), disk(process)

    before = second()
    after = [second() for _ in range(PLAIN)][-1]
    done = json.loads([l for l in client.stdout][-1])
    if client.wait():
        raise SystemExit("the client failed")
    writes = after[0] - before[0]
    row = ask("SELECT COUNT(*) AS n, SUM(amount) AS s FROM t", admin)[0]
    want = (ROWS + done["all"], 0) if kind == "insert" else (ROWS, done["all"])
    if (row["n"], int(row["s"])) != want:
        raise SystemExit(f"WRONG {row} instead of {want}")
    user, system = (b - a for a, b in zip(before[1], after[1]))
    result = dict(program=program, case=name, turn=turn, writes=writes, per_s=round(writes / PLAIN), cpu_us=round((user + system) / writes * 1e6, 1), system_us=round(system / writes * 1e6, 1), p50_us=done["p50_us"], p99_us=done["p99_us"],
                  switches=round((after[2] - before[2]) / writes, 2),
                  written=round((after[3]["write_bytes"] - before[3]["write_bytes"]) / writes))
    print("CASE", json.dumps(result), flush=True)
    process.kill()
    process.wait()
    return result


cases = [(login, kind, n) for login in (False, True) for kind in ("insert", "update") for n in (1, 16, 48)]
found = {}
for turn in range(int(sys.argv[2])):
    for which in cases:
        for program, red in PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]:
            result = case(program, red, turn, *which)
            found.setdefault(result["case"], {}).setdefault(program, []).append(result)
print("SUMMARY: medians old and new, median of the pairs, every pair")
for name, both in found.items():
    for what in ("cpu_us", "per_s", "p50_us", "p99_us", "switches", "written"):
        old, new = ([r[what] for r in both[p]] for p, _ in PROGRAMS)
        pairs = [100 * (b / a - 1) if a else 0 for a, b in zip(old, new)]
        print(f"{name:16} {what:9} {statistics.median(old):10.1f} {statistics.median(new):10.1f} {statistics.median(pairs):7.1f}%  "
              + " ".join(f"{p:6.1f}" for p in pairs))
print("END", flush=True)
