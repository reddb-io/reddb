"""pieces1045.py name=RED ...: what one changed row costs the writers while its pages go in, by the number of indexes.

A table of 1,000,000 rows. 60,000 random rows change, 500 with one statement, from 4 connections. Every
stop of the passes is counted from the server log. Then every row is counted over each index."""
import concurrent.futures, json, os, random, re, shutil, subprocess, sys, time, urllib.request

PROGRAMS = [a.split("=", 1) for a in sys.argv[1:]]
PORT, ROWS, CHANGED = 16300, 1_000_000, 60_000
WORK = os.path.abspath("work-pieces")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
ENV["RUST_LOG"] = "info,reddb_server::storage::unified::store::impl_pages=debug,reddb_server::storage::unified::store::checkpoint_slices=debug"


def http(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=600) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def lines():
    return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]


def case(name, red, indexes):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen([os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    try:
        for _ in range(300):
            try:
                http("/health/live")
                break
            except OSError:
                time.sleep(.1)
        columns = [f"c{i}" for i in range(4)]
        ask("CREATE TABLE t (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, " + ", ".join(f"{c} INTEGER NOT NULL" for c in columns) + ", note TEXT NOT NULL)")
        for c in columns[:indexes]:
            ask(f"CREATE INDEX t_{c} ON t ({c})")
        note = "x" * 100

        def load(first):
            ask("INSERT INTO t (id, amount, " + ", ".join(columns) + ", note) VALUES " + ",".join(
                f"({i}, 0, " + ", ".join(str(i * p % 100_003) for p in (7919, 104_729, 15_485_863, 32_452_843)) + f", '{note}')" for i in range(first, first + 1000)))

        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            list(pool.map(load, range(1, ROWS + 1, 1000)))
        http("/checkpoint", {})
        time.sleep(3)
        read = len(lines())
        ids = random.Random(1045).sample(range(1, ROWS + 1), CHANGED)
        began = time.time()
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda k: ask(f"UPDATE t SET amount = amount + 1 WHERE id IN ({','.join(map(str, ids[k:k + 500]))})"), range(0, CHANGED, 500)))
        updated = time.time() - began
        http("/checkpoint", {})
        took = time.time() - began
        rows = pieces = early = 0
        listed = ended = total = longest = pass_ms = 0.0
        saves = []
        for line in lines()[read:]:
            at = dict(re.findall(r"(\w+)=([\d.]+)", line))
            if "a delta went into its base in slices" in line:
                rows += int(at["rows"])
                pieces += int(at.get("slices") or at["pieces"])
                total += float(at["held_total_ms"])
                listed += float(at["list_held_ms"])
                ended += float(at["end_held_ms"])
                longest = max(longest, float(at["held_max_ms"]))
                pass_ms += float(at["took_ms"])
            elif "checkpoint held writers" in line:
                saves.append(int(at["held_ms"]))
            elif "end early" in line or "ends the" in line or "end the pieces" in line:
                early += 1
                print("   ", line.strip()[30:260], flush=True)
        print(f"PIECES {name:9} {indexes} indexes: {rows} rows in {pieces} pieces, {total * 1000 / max(rows, 1):6.2f} us per row "
              f"(list {listed:.0f} ms, end {ended:.0f} ms, all {total:.0f} ms), longest {longest:.1f} ms, passes {pass_ms / 1000:.1f} s, "
              f"ended early {early}, UPDATEs {updated:.1f} s, with the save {took:.1f} s, saves held {saves}", flush=True)
        counts = [ask("SELECT COUNT(*) AS n FROM t WHERE amount = 1")[0]["n"]]
        for c, p in zip(columns[:indexes], (7919, 104_729, 15_485_863, 32_452_843)):
            wrong = 0
            for i in ids[:200]:
                if i not in [r["id"] for r in ask(f"SELECT id FROM t WHERE {c} = {i * p % 100_003}")]:
                    wrong += 1
            counts.append(wrong)
        if counts != [CHANGED] + [0] * indexes:
            raise SystemExit(f"WRONG ROWS {name} {indexes}: {counts}")
    finally:
        process.kill()
        process.wait()


for turn in range(2):
    for indexes in (0, 1, 4):
        for name, red in PROGRAMS if turn % 2 == 0 else PROGRAMS[::-1]:
            case(name, red, indexes)
print("END", flush=True)
