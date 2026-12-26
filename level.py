"""B-1215: does a small table that is updated often stay fast?   level.py FOLDER name=PROGRAM...
100 rows, then 10,000 rows, all updated by every statement. A second client updates one row of another table all the time: its slowest answers show how long
the server holds others up. Turns: with a save in the middle, and without. The programs run in the given order, then in the opposite one."""
import json, sys, threading, time
FOLDER, NAMES = sys.argv[1], [a.split("=", 1) for a in sys.argv[2:]]
sys.argv = [sys.argv[0], FOLDER, "none"]
source = open("jump.py").read().replace("info,reddb_server::runtime::memory", "info,reddb::maintenance=info,reddb_server::runtime::memory").split("\nfor case in ")[0]
exec(source)


def slow(times): times = sorted(times); return f"{times[len(times) // 2]:.2f} / {times[int(len(times) * 0.99)]:.1f} / {times[-1]:.1f}"


def turn(name, program, save, rows, STATEMENTS):
    global PROGRAM
    PROGRAM = program
    s = Server("level", True)
    try:
        s.sql("CREATE TABLE s (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
        s.sql("CREATE TABLE other (id BIGINT PRIMARY KEY, v INTEGER NOT NULL)")
        s.sql("INSERT INTO s (id, v, note) VALUES " + ", ".join(f"({i}, 1, 'note {i}')" for i in range(rows)))
        s.sql("INSERT INTO other (id, v) VALUES " + ", ".join(f"({i}, 1)" for i in range(100)))
        time.sleep(0.5)
        stop, others = threading.Event(), []
        def second():
            c = Server.__new__(Server); c.port, c.con = s.port, None; n = 0
            while not stop.is_set():
                begin = time.perf_counter(); c.sql(f"UPDATE other SET v = v + 1 WHERE id = {n % 100}"); others.append((time.perf_counter() - begin) * 1000); n += 1; time.sleep(0.002)
        thread = threading.Thread(target=second); thread.start()
        parts, saves = [], ""
        for part in range(10):
            if save and part in (1, 5):
                begin = time.perf_counter(); s.post("/checkpoint", "{}"); saves += f"{(time.perf_counter() - begin) * 1000:.0f} "
            before, begin = s.cpu(), time.perf_counter()
            for _ in range(STATEMENTS // 10): s.sql("UPDATE s SET v = v + 1")
            parts.append(((time.perf_counter() - begin) * 1000 / (STATEMENTS // 10), (s.cpu() - before) / 1e6 / (STATEMENTS // 10), s.versions()))
        stop.set(); thread.join()
        value = s.sql("SELECT MIN(v), MAX(v), COUNT(*) FROM s")["result"]["records"][0]["values"]
        good = sorted(map(int, value.values())) == sorted([rows, STATEMENTS + 1, STATEMENTS + 1])
        text = re.sub(r"\x1b\[[0-9;]*m", "", open(s.path, errors="replace").read())
        steps = [(int(a), int(b)) for a, b in re.findall(r"reclaimed_versions=(\d+) elapsed_us=(\d+)", text)]
        print(f"| {name} | {rows} | {'yes' if save else 'no'} | " + " ".join(f"{p[0]:.1f}" for p in parts) + " | " + f"{parts[0][1]:.2f} -> {parts[-1][1]:.2f} | " + " ".join(p[2] for p in parts[::3]) + f" | {s.removed()[0]:,} in {s.removed()[1]} | {slow(others)} | {saves or '-'} | {'right' if good else 'WRONG ' + str(value)} |", flush=True)
        if steps: print(f"  {name}: a cleanup step takes " + ", ".join(f"{n} versions {t} us" for n, t in sorted(steps)[::max(1, len(steps) // 6)]))
        for line in [x for x in text.splitlines() if "paced MVCC" not in x and "auth disabled" not in x][:4]: print("  LOG " + line[:210])
        return good
    finally:
        s.proc.terminate(); s.proc.wait(60); shutil.rmtree(s.root, True)


print("| Program | rows | save | ms per statement, ten parts | cpu ms, first and last part | versions there | removed, in steps | other client: middle / slowest 1% / longest, ms | saves, ms | rows |\n|---|---|---|---|---|---|---|---|---|---|")
good = True
for rows, statements in ((100, 1000), (10000, 40)):
    for order in (NAMES, NAMES[::-1]):
        for name, program in order:
            for save in (False, True): good &= turn(name, os.path.abspath(program), save, rows, statements)
print("RESULT " + ("done" if good else "WRONG ROWS"))
