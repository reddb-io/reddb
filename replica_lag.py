# KIND=insert (default) or KIND=update (one of ROWS=10000 rows). RESTART=1: at the end, updates after a kill of the replica
# usage: replica_lag.py <red> <new work folder> [clients=8] [write seconds=60] [longest wait seconds=3600] [perf]
# A primary and one replica. <clients> connections write single rows over HTTP for a while, then stop.
# Every 10 seconds it prints what the replica has, both states and what each server used, until the replica
# has everything. At the end it compares every row.
import http.client, json, os, re, subprocess, sys, threading, time, urllib.error, urllib.request

RED, WORK = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
CLIENTS = int(sys.argv[3]) if len(sys.argv) > 3 else 8
SECONDS = float(sys.argv[4]) if len(sys.argv) > 4 else 60
LONGEST = float(sys.argv[5]) if len(sys.argv) > 5 else 3600
UPDATE = os.environ.get("KIND") == "update"
ROWS = int(os.environ.get("ROWS", "10000"))
PERF = "perf" in sys.argv[6:]
PRIMARY, REPLICA = 29700, 29710
TICK, HZ = 10, os.sysconf("SC_CLK_TCK")
os.makedirs(WORK)
env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
env["RED_BACKUP_ON_SHUTDOWN"] = "0"
procs = {}


def start(name, port, *extra):
    folder = os.path.join(WORK, name)
    os.makedirs(folder, exist_ok=True)
    log = open(folder + ".log", "ab")
    procs[name] = subprocess.Popen(
        [RED, "server", "--path", f"{folder}/data.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port + 1}", "--wire-bind", f"127.0.0.1:{port + 2}", *extra],
        stdout=log, stderr=subprocess.STDOUT, env=env, cwd=folder)
    for _ in range(300):
        if procs[name].poll() is not None:
            sys.exit(f"{name} stopped:\n" + open(folder + ".log", errors="replace").read()[-2000:])
        if get(port, "/health")[0]:
            return
        time.sleep(0.2)
    sys.exit(f"{name}: no answer")


def get(port, path, wait=20):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=wait) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, repr(e)


def sql(port, text, wait=300):
    request = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": text}).encode(), {"content-type": "application/json"})
    try:
        return json.loads(urllib.request.urlopen(request, timeout=wait).read())
    except urllib.error.HTTPError as e:
        return {"error": f"{e.code} {e.read().decode()[:300]}"}
    except Exception as e:
        return {"error": repr(e)}


def one(port, text):
    answer = sql(port, text)
    try:
        return list(answer["result"]["records"][0]["values"].values())
    except (KeyError, IndexError):
        return [str(answer)[:200]]


def metrics(port):
    out = {}
    for line in get(port, "/metrics")[1].splitlines():
        found = re.match(r"(reddb_[a-z_]+)(\{[^}]*\})? ([-0-9.e+]+)$", line)
        if found:
            out[found[1]] = out.get(found[1], 0) + float(found[3])
    return out


def used(name):
    """CPU seconds, bytes given to the disk, and memory in MB."""
    pid = procs[name].pid
    try:
        fields = open(f"/proc/{pid}/stat").read().rsplit(") ", 1)[1].split()
        disk = int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{pid}/io").read(), re.M)[1])
        memory = int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{pid}/status").read())[1]) // 1024
        return (int(fields[11]) + int(fields[12])) / HZ, disk, memory
    except (FileNotFoundError, TypeError):
        return 0.0, 0, 0


def threads(name):
    pid, out = procs[name].pid, {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            head, rest = open(f"/proc/{pid}/task/{tid}/stat").read().rsplit(") ", 1)
        except (FileNotFoundError, ProcessLookupError):
            continue
        fields = rest.split()
        label = head.split("(", 1)[1]
        out[label] = out.get(label, 0) + (int(fields[11]) + int(fields[12])) / HZ
    return out


def folder_size(name):
    total, parts = 0, {}
    base = os.path.join(WORK, name)
    for root, _, files in os.walk(base):
        for file in files:
            try:
                size = os.path.getsize(os.path.join(root, file))
            except OSError:
                continue
            total += size
            top = os.path.relpath(os.path.join(root, file), base).split(os.sep)[0]
            parts[top] = parts.get(top, 0) + size
    return total, ", ".join(f"{k} {v / 1e6:.0f} MB" for k, v in sorted(parts.items(), key=lambda x: -x[1])[:5])


print(subprocess.run([RED, "--version"], capture_output=True, text=True).stdout.strip(), f"{'updates' if UPDATE else 'inserts'}, {CLIENTS} clients, {SECONDS:.0f} s, {os.cpu_count()} CPUs", flush=True)
try:
    start("primary", PRIMARY, "--role", "primary")
    print(sql(PRIMARY, "CREATE TABLE t (id INT PRIMARY KEY, client INT, note TEXT)").get("error", "table made"))
    if UPDATE:
        for s in range(0, ROWS, 500):
            sql(PRIMARY, "INSERT INTO t (id, client, note) VALUES " + ", ".join(f"({i}, 0, 'note {i} of a small row')" for i in range(s, s + 500)))
    AT_START = [ROWS if UPDATE else 0]
    start("replica", REPLICA, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{PRIMARY + 1}")
    for _ in range(3000):
        if one(REPLICA, "SELECT COUNT(*) FROM t") == AT_START:
            break
        time.sleep(0.2)
    print("replica before the load:", one(REPLICA, "SELECT COUNT(*) FROM t"), flush=True)

    written, errors, end = [0] * CLIENTS, [], time.monotonic() + SECONDS

    def client(n):
        link, i = http.client.HTTPConnection("127.0.0.1", PRIMARY, timeout=60), 0
        while time.monotonic() < end:
            key = i * CLIENTS + n
            text = f"UPDATE t SET client = client + 1 WHERE id = {key * 7919 % ROWS}" if UPDATE else f"INSERT INTO t (id, client, note) VALUES ({key}, {n}, 'note {key} of a small row')"
            link.request("POST", "/query", json.dumps({"query": text}), {"content-type": "application/json"})
            answer = link.getresponse()
            body = answer.read()
            if answer.status != 200:
                errors.append(f"{answer.status} {body[:200]}")
            else:
                written[n] += 1
            i += 1

    workers = [threading.Thread(target=client, args=(n,)) for n in range(CLIENTS)]
    begun = time.monotonic()
    before = {name: used(name) for name in procs}
    at_start = dict(before)
    lines = threads("replica")
    [w.start() for w in workers]
    last, still, stopped_at, profiled = None, 0, None, False
    log_at = {name: 0 for name in procs}
    print("\n time | rows written | applied by replica | replica rows/s | bytes/s applied | durable on replica | state | primary: CPU, disk | replica: CPU, disk, memory", flush=True)
    while True:
        time.sleep(TICK)
        now = time.monotonic()
        writing = any(w.is_alive() for w in workers)
        if not writing and stopped_at is None:
            stopped_at = now
            print(f"writing stopped: {sum(written)} rows, {sum(written) / SECONDS:.0f} rows/s, {len(errors)} errors {errors[:2]}", flush=True)
        mp, mr = metrics(PRIMARY), metrics(REPLICA)
        code, health = get(REPLICA, "/health")
        try:
            state = json.loads(health).get("replication", {})
        except ValueError:
            state = {"state": f"{code} {health[:100]}"}
        after = {name: used(name) for name in procs}
        applied, size = mr.get("reddb_replication_apply_records_total", 0), mr.get("reddb_replication_apply_bytes_total", 0)
        previous = last or (begun, 0, 0)
        span = now - previous[0]
        rate = (applied - previous[1]) / span
        share = lambda name: f"{(after[name][0] - before[name][0]) / span * 100:.0f}% {(after[name][1] - before[name][1]) / span / 1e6:.1f} MB/s"
        print(f"{now - begun:5.0f} | {sum(written)} | {applied:.0f} | {rate:.0f} | {(size - previous[2]) / span:.0f} | "
              f"lsn {state.get('last_applied_lsn')} of {state.get('primary_lsn')}, primary: head {mp.get('reddb_wal_current_lsn', 0):.0f} durable {mp.get('reddb_replica_durable_lsn', 0):.0f} applied {mp.get('reddb_replica_applied_lsn', 0):.0f} | "
              f"{code} {state.get('state')} {state.get('last_error', '')[:120]} errors {mr.get('reddb_replica_apply_errors_total', 0):.0f} new copies {mp.get('reddb_replication_full_resync_total', 0):.0f} log kept {mp.get('reddb_primary_replica_wal_retained_bytes', 0) / 1e6:.0f} MB | "
              f"{share('primary')} | {share('replica')} {after['replica'][2]} MB", flush=True)
        for name in procs:
            with open(os.path.join(WORK, name + ".log"), errors="replace") as f:
                f.seek(log_at[name])
                for line in f.read().splitlines()[:6]:
                    if re.search(r"WARN|ERROR|error|panick", line):
                        print(f"      {name} log: {line[:260]}", flush=True)
                f.seek(0, 2)
                log_at[name] = f.tell()
        still = still + 1 if last and applied == last[1] else 0
        last, before = (now, applied, size), after
        if stopped_at is not None:
            if PERF and not profiled:
                profiled = True
                data = os.path.join(WORK, "perf.data")
                subprocess.run(["sudo", "perf", "record", "-q", "-F", "199", "-g", "-o", data, "-p", str(procs["replica"].pid), "--", "sleep", "10"], capture_output=True)
                for how in (["--no-children"], ["--children"]):
                    text = subprocess.run(["sudo", "perf", "report", "-i", data, "--stdio", "-g", "none", "--percent-limit", "1", *how], capture_output=True, text=True).stdout
                    print("perf", how, "\n".join(line for line in text.splitlines() if line.strip() and not line.startswith("#"))[:6000], flush=True)
            count = one(REPLICA, "SELECT SUM(client) FROM t" if UPDATE else "SELECT COUNT(*) FROM t")
            print(f"      visible on the replica: {count}", flush=True)
            if count == [sum(written)]:
                print(f"RESULT the replica has every row {now - stopped_at:.0f} s after the writing stopped")
                break
            if now - stopped_at > LONGEST:
                print(f"RESULT after {LONGEST:.0f} s the replica has {count} of {sum(written)}")
                break
            if still >= 18:
                print(f"RESULT stopped: nothing new on the replica for {still * TICK} s, it has {count} of {sum(written)}")
                break
    total = max(sum(written), 1)
    print("PER CHANGE", " | ".join(f"{name}: {(used(name)[0] - at_start[name][0]) / total * 1e6:.0f} us CPU, {(used(name)[1] - at_start[name][1]) / total / 1000:.1f} KB to disk" for name in procs), f"| {sum(written) / SECONDS:.0f} changes/s")
    print("replica, CPU seconds by thread:", ", ".join(f"{k} {v - lines.get(k, 0):.1f}" for k, v in sorted(threads("replica").items(), key=lambda x: -x[1])[:10]))
    for text in ("SELECT COUNT(*), MIN(id), MAX(id), SUM(id), SUM(client) FROM t",):
        a, b = one(PRIMARY, text), one(REPLICA, text)
        print("PASS" if a == b else "FAIL", text, a, b)
    if os.environ.get("RESTART"):
        procs["replica"].kill(); procs["replica"].wait()
        start("replica", REPLICA, "--role", "replica", "--primary-addr", f"http://127.0.0.1:{PRIMARY + 1}")
        want = one(PRIMARY, "SELECT SUM(client) FROM t")[0]
        # Do readers of the replica wait while it reads the table for the first update?
        waits, reading, base = [], [True], used("replica")[2]
        def reader():
            link = http.client.HTTPConnection("127.0.0.1", REPLICA, timeout=600)
            n = 0
            while reading[0]:
                n += 1; t = time.monotonic()
                link.request("POST", "/query", json.dumps({"query": f"SELECT client FROM t WHERE id = {n * 7919 % ROWS}"}), {"content-type": "application/json"})
                ok = link.getresponse(); ok.read(); waits.append(time.monotonic() - t); time.sleep(0.002)
        def peak():
            return int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{procs['replica'].pid}/status").read())[1]) // 1024
        r = threading.Thread(target=reader); r.start(); time.sleep(3)
        print(f"READERS before the first update: {len(waits)} point reads, slowest {max(waits) * 1000:.1f} ms, memory {base} MB, peak {peak()} MB", flush=True); waits.clear()
        reach = one(PRIMARY, "SELECT client FROM t WHERE id = 1"); begun = time.monotonic()
        sql(PRIMARY, "UPDATE t SET client = client + 1 WHERE id = 1"); want += 1
        while one(REPLICA, "SELECT client FROM t WHERE id = 1") != [reach[0] + 1] and time.monotonic() - begun < 900: time.sleep(0.005)
        first = time.monotonic() - begun; reading[0] = False; r.join()
        print(f"FIRST UPDATE after a kill, {ROWS} rows: visible on the replica after {first * 1000:.0f} ms; {len(waits)} point reads meanwhile, slowest {max(waits or [0]) * 1000:.1f} ms; memory {used('replica')[2]} MB, peak {peak()} MB", flush=True)
        for part, amount in (("next", 1000),):
            begun = time.monotonic()
            for i in range(amount):
                sql(PRIMARY, f"UPDATE t SET client = client + 1 WHERE id = {(i * 104729 + amount) % ROWS}")
            sent, want = time.monotonic() - begun, want + amount
            while one(REPLICA, "SELECT SUM(client) FROM t") != [want] and time.monotonic() - begun < 900:
                time.sleep(0.05)
            print(f"AFTER A KILL of the replica, {part} {amount} updates: sent in {sent:.2f} s, all there after {time.monotonic() - begun:.2f} s, memory {used('replica')[2]} MB", flush=True)
    print("FAIL" if errors else "PASS", "every write answered 200:", len(errors), "errors")
    for name in procs:
        print(name, "folder:", *folder_size(name))
    for name in procs:
        print(f"--- last lines of the {name}'s log")
        print("\n".join(line[:300] for line in open(os.path.join(WORK, name + ".log"), errors="replace").read().splitlines()[-15:]))
finally:
    for p in procs.values():
        p.kill()
        p.wait()
