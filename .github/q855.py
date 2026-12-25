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
    process = subprocess.Popen(["taskset", "-c", "0-1", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", *([] if login else ["--no-auth"]),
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


def case(disk, red, turn, kind, queues, inserts, waiting=1000):
    global WORK
    WORK = {"disk": os.path.abspath("work"), "memory": "/dev/shm/b855-work"}[disk]
    process, _, _ = start(red, False)
    ask("CREATE TABLE t (id BIGINT, v TEXT)", "")
    fill(waiting)
    ask("QUEUE GROUP CREATE q g", "")
    http("/checkpoint", {})
    time.sleep(2)
    client = subprocess.Popen(["taskset", "-c", "2-3", CLIENT, f"127.0.0.1:{PORT + 2}", kind, str(queues), str(inserts), str(WARM),
                               str(PLAIN + 1)], env=ENV, stdout=subprocess.PIPE, text=True)

    def second():
        line = client.stdout.readline().split()
        if len(line) != 2:
            raise SystemExit("the client failed " + open(WORK + "/log", errors="replace").read()[-1000:])
        return [int(x) for x in line], cpu(process)

    before = second()
    after = [second() for _ in range(PLAIN)][-1]
    done = json.loads([l for l in client.stdout][-1])
    if client.wait():
        raise SystemExit("the client failed")
    want = waiting + (done["queue_all"] if kind == "push" else 0)
    if length() != want:
        raise SystemExit(f"WRONG {length()} waiting instead of {want}")
    stored = int(next(iter(ask("SELECT COUNT(*) FROM t", "")[0].values())))
    if stored != done["insert_all"]:
        raise SystemExit(f"WRONG {stored} rows instead of {done['insert_all']}")
    queue_s, insert_s = ((b - a) / PLAIN for a, b in zip(before[0], after[0]))
    cores = (sum(after[1]) - sum(before[1])) / PLAIN
    result = dict(case=f"{disk}-{kind}{queues}-insert{inserts}", turn=turn, queue_s=round(queue_s, 1),
                  insert_s=round(insert_s, 1), cores=round(cores, 2), **done)
    print("CASE", json.dumps(result), flush=True)
    process.kill()
    process.wait()
    shutil.rmtree(WORK, True)
    return result


CASES = [("push", 1, 0), ("push", 8, 0), ("push", 48, 0), ("work", 1, 0), ("work", 8, 0), ("work", 48, 0),
         ("work", 0, 8), ("work", 8, 8), ("push", 8, 8)]
found = {}
for turn in range(int(sys.argv[2])):
    for which in CASES if turn % 2 == 0 else CASES[::-1]:
        for disk in ("disk", "memory") if turn % 2 == 0 else ("memory", "disk"):
            result = case(disk, PROGRAMS[0][1], turn, *which)
            found.setdefault(result["case"], []).append(result)
names = ("queue_s", "insert_s", "cores", "push_p50_us", "push_p99_us", "read_p50_us", "read_p99_us", "ack_p50_us",
         "ack_p99_us", "insert_p50_us", "insert_p99_us")
print("SUMMARY: medians\n" + f"{'case':24}" + "".join(f"{n.removesuffix('_us'):>11}" for n in names))
for name in sorted(found):
    print(f"{name:24}" + "".join(f"{statistics.median(r[n] for r in found[name]):11.1f}" for n in names))
print("END", flush=True)
