"""fence_wait.py TURNS NAME=PROGRAM...   The longest wait of a write while checkpoints begin, one every 3 seconds.
Loads: foreign (8 clients INSERT one row into a table with a foreign key), kv (8 clients BEGIN, KV PUT, COMMIT),
plain (8 clients INSERT into a table without one). Beside each, 4 clients INSERT into another plain table.
Loopback, made-up data, a fresh server per turn. Server on CPUs 0 and 1."""
import json, multiprocessing as mp, os, shutil, statistics, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
TURNS = int(sys.argv[1]); sides = [a.split("=", 1) for a in sys.argv[2:]]
WIRE, HTTP, SECONDS = 45798, 45796, 45
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame


def client(kind, k, end, q):
    if os.cpu_count() > 3:
        os.sched_setaffinity(0, {2, 3})
    w = Wire(); w.s.settimeout(120); out = []; errors = {}; n = 0
    while time.time() < end:
        n += 1; i = k * 10_000_000 + n
        sql = {"foreign": [f"INSERT INTO pets (id, owner) VALUES ({i}, {i % 100})"],
               "kv": ["BEGIN", f"KV PUT cache.k{i % 50000} = 'v{i}'", "COMMIT"],
               "plain": [f"INSERT INTO plain (id, n) VALUES ({i}, 1)"],
               "other": [f"INSERT INTO other (id, n) VALUES ({i}, 1)"]}[kind]
        t = time.time()
        try:
            for s in sql: w.query(frame(s))
            out.append(time.time() - t)
        except RuntimeError as e:
            errors[repr(e)[:160]] = errors.get(repr(e)[:160], 0) + 1
            if len(sql) > 1:
                try: w.query(frame("ROLLBACK"))
                except RuntimeError: pass
    q.put((kind, out, errors))


def turn(number, load, name, red):
    D = tempfile.mkdtemp(prefix="trial-", dir="/tmp"); p = None
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    env.update(REDDB_MEMORY_BUDGET=str(1 << 30), RUST_LOG="info")
    log = open(D + "/log", "ab")
    try:
        p = subprocess.Popen(["taskset", "-c", "0,1", red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        began = time.time(); w = None
        while w is None and time.time() - began < 60:
            try: w = Wire()
            except (OSError, EOFError): time.sleep(.05)
        for s in ["CREATE TABLE owners (id BIGINT PRIMARY KEY)", "CREATE TABLE pets (id BIGINT PRIMARY KEY, owner BIGINT, FOREIGN KEY (owner) REFERENCES owners (id))",
                  "CREATE TABLE plain (id BIGINT PRIMARY KEY, n BIGINT)", "CREATE TABLE other (id BIGINT PRIMARY KEY, n BIGINT)", "KV PUT cache.first = 'x'",
                  "INSERT INTO owners (id) VALUES " + ", ".join(f"({i})" for i in range(100))]:
            w.query(frame(s))
        q = mp.Queue(); end = time.time() + SECONDS
        many = [mp.Process(target=client, args=(load if k < 8 else "other", k + 1, end, q)) for k in range(12)]
        saves = []; refused = [0]
        def save():
            while time.time() < end - 6:
                time.sleep(3); t = time.time()
                try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=120).read(); saves.append(time.time() - t)
                except urllib.error.HTTPError: refused[0] += 1
        for x in many: x.start()
        s = threading.Thread(target=save); s.start()
        got = [q.get(timeout=SECONDS + 200) for _ in many]
        for x in many: x.join()
        s.join()
        line = dict(load=load, turn=number, program=name, checkpoints=len(saves), refused=refused[0], checkpoint_s=round(statistics.median(saves), 2) if saves else None, checkpoint_max_s=round(max(saves), 2) if saves else None)
        for kind in (load, "other"):
            all_ = sorted(x for k, out, _ in got if k == kind for x in out)
            line[kind] = dict(per_s=round(len(all_) / SECONDS), p50_ms=round(all_[len(all_) // 2] * 1e3, 2), p999_ms=round(all_[len(all_) * 999 // 1000] * 1e3), longest_ms=round(all_[-1] * 1e3), over_1_s=sum(x > 1 for x in all_), over_4_s=sum(x > 4 for x in all_))
        line["errors"] = {k: v for _, _, e in got for k, v in e.items()}
        print("FENCE", json.dumps(line), flush=True)
        return line
    except Exception as e:
        print("FENCEFAIL", load, name, repr(e)[:500], open(D + "/log", errors="replace").read()[-800:], flush=True)
    finally:
        if p: p.kill(); p.wait()
        shutil.rmtree(D, True)


lines = []
for load in ("foreign", "kv", "plain"):
    for number in range(1, TURNS + 1):
        for name, red in sides if number % 2 else sides[::-1]:
            lines.append(turn(number, load, name, red))
print("\n| Load | Program | Writes/s | Longest write | Writes over 1 s | Longest beside it | Checkpoint |\n|---|---|---|---|---|---|---|")
for load in ("foreign", "kv", "plain"):
    for name, _ in sides:
        L = [x for x in lines if x and x["load"] == load and x["program"] == name]
        if L: m = lambda f: statistics.median(f(x) for x in L); print(f"| {load} | {name} | {m(lambda x: x[load]['per_s']):.0f} | {m(lambda x: x[load]['longest_ms']):.0f} ms | {m(lambda x: x[load]['over_1_s']):.0f} | {m(lambda x: x['other']['longest_ms']):.0f} ms | {m(lambda x: x['checkpoint_s'] or 0):.2f} s |")
print("END fails", sum(x is None for x in lines), flush=True)
