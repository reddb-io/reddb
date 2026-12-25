"""queues.py CLIENT TURNS old=RED new=RED: QUEUE PUSH and QUEUE POP with many waiting messages.

A queue is filled and saved. Then each connection pushes one message and pops one, so
the number of waiting messages stays the same; or it only pushes. Both programs in
alternating order, a new server for every case. Loopback, made-up data."""
import json, os, secrets, shutil, statistics, subprocess, sys, time, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, WARM, PLAIN = 16100, 3, 10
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


def fill(waiting):
    ask("CREATE QUEUE q", "")
    for first in range(1, waiting + 1, 250):
        ask("QUEUE PUSH q BATCH (" + ", ".join(f"'m-{i}-{i:0>100}'" for i in range(first, min(first + 250, waiting + 1))) + ")", "")


def memory(process):
    return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{process.pid}/status") if l.startswith("VmRSS"))


def length():
    return int(next(iter(ask("QUEUE LEN q", "")[0].values())))


def case(program, red, turn, kind, connections, waiting):
    process, _, _ = start(red, False)
    fill(waiting)
    http("/checkpoint", {})
    time.sleep(2)
    client = subprocess.Popen(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(connections), str(WARM),
                               str(PLAIN + 1), str(waiting)], env=ENV, stdout=subprocess.PIPE, text=True)

    def second():
        line = client.stdout.readline()
        if not line.strip().isdigit():
            raise SystemExit("the client failed " + open(WORK + "/log", errors="replace").read()[-1000:])
        return int(line), cpu(process)

    before = second()
    after = [second() for _ in range(PLAIN)][-1]
    done = json.loads([l for l in client.stdout][-1])
    if client.wait():
        raise SystemExit("the client failed")
    turns = after[0] - before[0]
    want = waiting + done["all"] - done["popped"]
    if length() != want:
        raise SystemExit(f"WRONG {length()} waiting instead of {want}")
    spent = sum(after[1]) - sum(before[1])
    result = dict(program=program, case=f"{kind}-{connections}-{waiting}", turn=turn, per_s=round(turns / PLAIN, 1),
                  cpu_us=round(spent / max(turns, 1) * 1e6, 1), **done)
    print("CASE", json.dumps(result), flush=True)
    process.kill()
    process.wait()
    return result


def large(program, red, waiting=1_000_000):
    """The memory of the server with a million waiting messages, and its first POPs."""
    process, _, _ = start(red, False)
    began = time.time()
    fill(waiting)
    filled = time.time() - began
    http("/checkpoint", {})
    time.sleep(5)
    sizes, pops = [memory(process)], []
    for number in range(1, 6):
        began = time.time()
        if f"m-{number}-" not in str(ask("QUEUE POP q", "")):
            raise SystemExit("WRONG message")
        pops.append(round((time.time() - began) * 1000, 2))
        sizes.append(memory(process))
    print("LARGE", json.dumps(dict(program=program, waiting=waiting, fill_s=round(filled, 1), mib=sizes, pop_ms=pops)), flush=True)
    process.kill()
    process.wait()


cases = [("cycle", 1, 200), ("cycle", 8, 200), ("cycle", 1, 1000), ("cycle", 1, 10_000), ("cycle", 1, 50_000),
         ("cycle", 8, 50_000), ("push", 1, 200), ("push", 8, 200)]
found = {}
for turn in range(int(sys.argv[2])):
    for which in cases:
        for program, red in PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]:
            result = case(program, red, turn, *which)
            found.setdefault(result["case"], {}).setdefault(program, []).append(result)
print("SUMMARY: medians old and new, median of the pairs, every pair")
for name, both in found.items():
    for what in ("per_s", "cpu_us", "push_p50_us", "push_p99_us", "pop_p50_us", "pop_p99_us"):
        old, new = ([r[what] for r in both[p]] for p, _ in PROGRAMS)
        pairs = [100 * (b / a - 1) if a else 0 for a, b in zip(old, new)]
        print(f"{name:16} {what:12} {statistics.median(old):10.1f} {statistics.median(new):10.1f} {statistics.median(pairs):8.1f}%  "
              + " ".join(f"{p:7.1f}" for p in pairs))
for program, red in PROGRAMS * 2:
    large(program, red)
print("END", flush=True)
