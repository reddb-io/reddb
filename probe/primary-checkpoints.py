"""primary-checkpoints.py ROWS PROGRAM     B-880: does a primary go on with checkpoints by volume once it has had a first one?
The program is not changed. Loopback, made-up data, one client, Linux. Needs commits.py and nothing else beside it.
  as-is     a primary loads ROWS rows, as today
  first     the same, with one checkpoint by hand after 40,000 rows
  at-end    the same as as-is, with one checkpoint by hand after the load: the start then reads all rows and replays nearly nothing
  single    a single server, for comparison
Each: rows/s, longest INSERT, checkpoints and whole copies from the server's log, size of each log, memory, start after kill -9.
Then: does VACUUM remove old row versions on a primary (B-882)?"""
import collections, re, statistics, sys
from pathlib import Path
total, red = int(sys.argv[1]), sys.argv[2]
sys.argv = ["commits.py", "none"]
exec(Path(__file__).with_name("commits.py").read_text("utf8").split("\nif sys.argv[1]")[0])
ENV = {**ENV, "RUST_LOG": "info,reddb::checkpoint=debug", "NO_COLOR": "1"}
W = os.path.abspath("wprimary"); FIRST = 40000; notes = []

def rss(p): return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{p.pid}/status") if l.startswith("VmRSS"))
def said(name): return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(f"{W}/{name}.log", errors="replace").read().splitlines()]
def sizes():
    out = collections.Counter()
    for f in Path(W + "/a").rglob("*"):
        if not f.is_file(): continue
        n = f.name
        kind = "local log" if "uwal" in n else "replication log" if ".primary-replica" in str(f) else "data file" if n == "a.rdb" else "other"
        out[kind] += f.stat().st_size / 2**20
    return {k: round(v, 1) for k, v in out.items()}
def checkpoint():
    t = time.time(); s, b = http(P, "/checkpoint", {})
    if s != 200: raise SystemExit(f"checkpoint: {s} {b[:300]}")
    return time.time() - t

print("| case | rows per INSERT | rows/s after the first 40,000 | longest INSERT, ms | checkpoint by hand, s | checkpoints by volume | whole copies | local log, MB | replication log, MB | data file, MB | memory, MB | start after kill, s |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|", flush=True)
for turn in range(2):
    for batch in (500, 4000, 9000):
        cases = ["as-is", "first", "at-end", "single"]
        for case in cases if turn == 0 else cases[::-1]:
            more = [] if case == "single" else ["--role", "primary"]
            shutil.rmtree(W, True); p = start(red, "a", P, *more); c = Wire(P + 2)
            c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
            waits = []; hand = 0.0; done = 0; marked = False
            while done + batch <= total:
                s = "INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i},{i % 97},'text of row {i}')" for i in range(done, done + batch))
                t = time.perf_counter(); c.query(s); took = time.perf_counter() - t; done += batch
                if done > FIRST + batch: waits.append(took)
                if not marked and done >= FIRST:
                    marked = True
                    if case == "first": hand = checkpoint()
            if case == "at-end": hand = checkpoint()
            time.sleep(1); mem = rss(p); size = sizes(); lines = said("a"); before = len(lines)
            copies = collections.Counter((re.search(r'reason="?([^"]+?)"?$', l) or [0, "?"])[1][:90] for l in lines if "republishes a whole" in l and "collection=t " in l + " ")
            volume = sum("volume delta checkpoint completed" in l or "first publication completed" in l for l in lines)
            p.kill(); p.wait(); since = time.time(); q = start(red, "a", P, *more)
            count = must(P, "SELECT COUNT(*) AS c FROM t")[0]["c"]; again = time.time() - since; q.kill(); q.wait()
            if count != done: raise SystemExit(f"WRONG {case} {batch}: {count} of {done}")
            print(f"| {case} | {batch:,} | {len(waits) * batch / sum(waits):,.0f} | {max(waits) * 1000:.0f} | {hand:.2f} | {volume} | {sum(copies.values())} | {size.get('local log', 0)} | {size.get('replication log', 0)} | {size.get('data file', 0)} | {mem} | {again:.1f} |", flush=True)
            notes.append((case, batch, dict(copies), size))
            if turn == 0: shutil.copy(f"{W}/a.log", f"primary-{case}-{batch}.log")
print()
for n in notes: print(*n)

print("\nVACUUM on a primary and on a single server: 50,000 rows, each updated 4 times")
for role in ("primary", "single"):
    more = ["--role", "primary"] if role == "primary" else []
    shutil.rmtree(W, True); p = start(red, "a", P, *more); c = Wire(P + 2)
    c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
    for k in range(0, 50000, 1000): c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i},0,'text of row {i}')" for i in range(k, k + 1000)))
    print(role, "memory after the load", rss(p))
    for r in range(4):
        for k in range(0, 50000, 1000): c.query(f"UPDATE t SET n = n + 1 WHERE id >= {k} AND id < {k + 1000}")
    print(role, "memory after the updates", rss(p)); time.sleep(20); print(role, "memory 20 s later", rss(p))
    for _ in range(2):
        t = time.time(); s, b = http(P, "/query", {"query": "VACUUM t"}); print(role, s, round(time.time() - t, 2), "s", b[:700], "memory", rss(p), flush=True)
    print(role, "rows and sum", must(P, "SELECT COUNT(*) AS c, SUM(n) AS s FROM t")); p.kill(); p.wait()
    q = start(red, "a", P, *more); print(role, "after kill and start", must(P, "SELECT COUNT(*) AS c, SUM(n) AS s FROM t"), "memory", rss(q)); q.kill(); q.wait()
print("END")
