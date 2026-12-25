"""full1046.py ROUNDS name=RED ...: a full disk that gets room again, beside writers and checkpoints.
Every confirmed row must be there after a kill and a restart; no client may hang; an idle server must be idle.
Made-up data, loopback."""
import collections, json, os, random, subprocess, sys, threading, time, urllib.error, urllib.request

ROUNDS, PROGRAMS = int(sys.argv[1]), [a.split("=", 1) for a in sys.argv[2:]]
PORT, DISK = 16100, os.path.abspath("disk")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
CLIENTS = 16


def http(path, body=None, timeout=20):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(),
                                     {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as answer:
            text = answer.read().decode()
    except urllib.error.HTTPError as error:
        return {"ok": False, "error": error.read().decode()[:300]}
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql}, 60)
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def start(red):
    log = open("server.log", "ab")
    process = subprocess.Popen([os.path.abspath(red), "server", f"--path={DISK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log)
    for _ in range(600):
        if process.poll() is not None:
            break
        try:
            http("/health/live")
            return process
        except OSError:
            time.sleep(.1)
    raise SystemExit("does not start " + open("server.log", errors="replace").read()[-1500:])


def cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return sum(int(x) for x in fields[11:13]) / os.sysconf("SC_CLK_TCK")


def one_round(name, red, seed):
    chance = random.Random(seed)
    subprocess.run(["sudo", "umount", DISK], stderr=subprocess.DEVNULL)
    os.makedirs(DISK, exist_ok=True)
    subprocess.run(["sudo", "mount", "-t", "tmpfs", "-o", f"size=400M,uid={os.getuid()},mode=700", "tmpfs", DISK], check=True)
    process = start(red)
    ask("CREATE TABLE t (id BIGINT PRIMARY KEY, note TEXT)")
    kept, hung, errors, broken = [], [], collections.Counter(), []
    over, full, phase = threading.Event(), threading.Event(), ["room"]
    done = collections.Counter()

    def write(number):
        k = number * 10_000_000
        while not over.is_set():
            k += 1
            began, at = time.time(), phase[0]
            try:
                found = http("/query", {"query": f"INSERT INTO t (id, note) VALUES ({k}, '{'x' * 900}')"})
            except Exception as error:  # noqa: BLE001
                took = time.time() - began
                (hung if took > 15 else broken).append((at, round(took, 1), repr(error)[:120]))
                time.sleep(.05)
                continue
            if found.get("ok", True):
                kept.append(k)
                done[at] += 1
            else:
                errors[at, str(found.get("error"))[:170]] += 1
                time.sleep(.01)

    def save():
        while not over.is_set():
            try:
                http("/checkpoint", {})
            except Exception as error:  # noqa: BLE001
                broken.append(("checkpoint", repr(error)[:120]))
            time.sleep(chance.choice((0, .05, .3)))

    def fill():
        with open(DISK + "/filler", "wb", buffering=0) as f:
            while full.is_set():
                try:
                    f.write(b"\0" * (1 << 20))
                except OSError:
                    try:
                        f.write(b"\0" * 4096)
                    except OSError:
                        time.sleep(.001)

    threads = [threading.Thread(target=write, args=(n,)) for n in range(1, CLIENTS + 1)] + [threading.Thread(target=save)]
    [t.start() for t in threads]
    time.sleep(1.5 + chance.random())
    phase[0] = "full"
    full.set()
    filler = threading.Thread(target=fill)
    filler.start()
    time.sleep(3)
    full.clear()
    filler.join()
    os.remove(DISK + "/filler")
    phase[0] = "room again"
    time.sleep(3)
    over.set()
    [t.join() for t in threads]
    alive = process.poll() is None
    try:
        rows = ask("SELECT COUNT(*) FROM t")
    except BaseException as error:  # noqa: BLE001
        rows = repr(error)[:200]
    idle = 0
    if alive:
        before = cpu(process)
        time.sleep(3)
        idle = (cpu(process) - before) / 3
        process.kill()
    process.wait()
    process = start(red)
    there = set()
    for number in range(1, CLIENTS + 1):
        at = number * 10_000_000
        there |= {int(r["id"]) for r in ask(f"SELECT id FROM t WHERE id BETWEEN {at} AND {at + 9_999_999}")}
    missing = [k for k in kept if k not in there]
    ask("INSERT INTO t (id, note) VALUES (1, 'after')")
    process.kill()
    process.wait()
    print(f"{name} {seed}: confirmed {dict(done)}, missing after the restart {len(missing)} {sorted(missing)[:5]}, hung {len(hung)} {hung[:2]}, "
          f"broken connections {len(broken)} {broken[:1]}, alive {alive}, idle CPU {idle:.2f} cores, count before the kill {rows}", flush=True)
    for (at, text), count in errors.most_common(4):
        print(f"     {count} x {at}: {text}", flush=True)
    return len(missing), len(hung), int(idle > .5)


totals, failed = {}, []
for seed in range(ROUNDS):
    for name, red in PROGRAMS:
        try:
            got = one_round(name, red, seed)
        except SystemExit as error:
            failed.append(f"{name} {seed}: {str(error)[:600]}")
            print("ROUND FAILED", failed[-1], flush=True)
            subprocess.run(["pkill", "-9", "-f", "a.rdb"])
            time.sleep(1)
            continue
        totals[name] = [a + b for a, b in zip(totals.get(name, (0, 0, 0)), got)]
for name, (missing, hung, busy) in totals.items():
    print(f"SUMMARY {name}: {ROUNDS} rounds, {missing} confirmed rows missing, {hung} requests hung, {busy} rounds with a busy idle server, "
          f"{sum(f.startswith(name + ' ') for f in failed)} rounds failed")
print("END", flush=True)
