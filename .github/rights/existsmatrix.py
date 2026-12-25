"""existsmatrix.py name=RED ...: does the time of EXISTS and IN (SELECT) grow with outer x inner?

Outer tables of 100, 1,000 and 10,000 rows, inner tables of 100 and 100,000 rows, joined over
the primary key of the inner table. Half of the outer rows have a partner. Each statement is
sent three times, the median counts; a statement over the limit is stopped and named.
Every answer is compared with the right count. Loopback, made-up data."""
import json, os, shutil, statistics, subprocess, sys, time, urllib.error, urllib.request

PORT, WORK, LIMIT = 16300, os.path.abspath("work-exists"), 60
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | dict(RUST_LOG="warn")
OUTER, INNER = [100, 1_000, 10_000], [100, 100_000]
FORMS = [
    ("EXISTS, key alone", "SELECT COUNT(*) AS n FROM o{o} WHERE EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref)", 1),
    ("EXISTS, key and side", "SELECT COUNT(*) AS n FROM o{o} WHERE EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref AND i{i}.side = 1)", 2),
    ("EXISTS, key and one id", "SELECT COUNT(*) AS n FROM o{o} WHERE EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref AND i{i}.id = 1)", 0),
    ("IN, all", "SELECT COUNT(*) AS n FROM o{o} WHERE ref IN (SELECT id FROM i{i})", 1),
    ("IN, side", "SELECT COUNT(*) AS n FROM o{o} WHERE ref IN (SELECT id FROM i{i} WHERE side = 1)", 2),
    ("IN, one id", "SELECT COUNT(*) AS n FROM o{o} WHERE ref IN (SELECT id FROM i{i} WHERE id = 1)", 0),
    ("JOIN, key alone", "SELECT COUNT(*) AS n FROM o{o} JOIN i{i} ON i{i}.id = o{o}.ref", 1),
    ("JOIN, key and side", "SELECT COUNT(*) AS n FROM o{o} JOIN i{i} ON i{i}.id = o{o}.ref WHERE i{i}.side = 1", 2),
]


# Writes: the statement, then the SELECT that shows its rows, then what puts everything back.
WRITES = [
    ("INSERT, NOT EXISTS", "INSERT INTO target (id, ref) SELECT id, ref FROM o{o} WHERE NOT EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref)",
     "SELECT COUNT(*) AS n FROM target", "DELETE FROM target", 3),
    ("UPDATE, EXISTS", "UPDATE o{o} SET mark = 1 WHERE EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref)",
     "SELECT COUNT(*) AS n FROM o{o} WHERE mark = 1", "UPDATE o{o} SET mark = 0", 1),
    ("DELETE, EXISTS", "DELETE FROM o{o} WHERE EXISTS (SELECT 1 FROM i{i} WHERE i{i}.id = o{o}.ref AND i{i}.id = 1)",
     "SELECT COUNT(*) AS n FROM o{o}", None, 4),
]


def ask(sql, limit=300):
    body = json.dumps(dict(query=sql)).encode()
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}/query", body, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=limit) as answer:
            found = json.loads(answer.read())
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{error.code} {error.read().decode()[:200]} for {sql[:80]}")
    if not found.get("ok", True):
        raise RuntimeError(str(found)[:300])
    return [r["values"] for r in found["result"]["records"]] if found.get("result") else []


def start(red):
    log = open("exists-server.log", "ab")
    process = subprocess.Popen(["taskset", "-c", "0-2", os.path.abspath(red), "server", f"--path={WORK}/a.rdb", "--no-auth",
                                "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}",
                                "--wire-bind", f"127.0.0.1:{PORT + 2}"], env=ENV, stdout=log, stderr=log, cwd=WORK)
    for _ in range(600):
        try:
            ask("SELECT 1 AS n")
            return process
        except OSError:
            if process.poll() is not None:
                break
            time.sleep(.1)
    raise SystemExit("does not start: " + open("exists-server.log", errors="replace").read()[-1500:])


def ref(at, inner):
    """Every second row has a partner; the partners lie evenly over the inner table."""
    return (at * 7919) % inner if at % 2 == 0 else inner + at


def right(outer, inner, kind):
    refs = [ref(at, inner) for at in range(outer)]
    if kind == 3:
        return sum(1 for r in refs if r >= inner)
    if kind == 4:
        return outer - right(outer, inner, 0)
    return sum(1 for r in refs if r < inner and (kind == 1 or kind == 2 and r % 10 == 1 or kind == 0 and r == 1))


def fill(name, columns, rows):
    ask(f"CREATE TABLE {name} ({columns})")
    for at in range(0, len(rows), 1000):
        names = ", ".join(column.split()[0] for column in columns.split(", "))
        ask(f"INSERT INTO {name} ({names}) VALUES " + ",".join(str(r) for r in rows[at:at + 1000]))


def memory(process):
    return int(next(l for l in open(f"/proc/{process.pid}/status") if l.startswith("VmRSS")).split()[1]) // 1024


for name, red in (a.split("=", 1) for a in sys.argv[1:]):
    print(f"\n#### {name}: ms per statement (median of three), * = wrong count, server memory after the line")
    shutil.rmtree(WORK, True); os.makedirs(WORK)
    process = start(red)
    for inner in INNER:
        fill(f"i{inner}", "id INTEGER PRIMARY KEY, side INTEGER, note TEXT", [(at, at % 10, f"note {at}") for at in range(inner)])
    # The refs of an outer table depend on the inner one, so there is one outer table for each pair.
    for inner in INNER:
        for outer in OUTER:
            fill(f"o{outer}_{inner}", "id INTEGER PRIMARY KEY, ref INTEGER, mark INTEGER", [(at, ref(at, inner), 0) for at in range(outer)])
    ask("CREATE TABLE target (id INTEGER PRIMARY KEY, ref INTEGER)")
    ask("CHECKPOINT")
    print(f"{'':24} {'inner':>8} " + " ".join(f"{f'outer {o:,}':>14}" for o in OUTER) + f" {'MB':>6}")
    for title, sql, kind in FORMS:
        for inner in INNER:
            cells, stopped = [], False
            for outer in OUTER:
                if stopped:
                    cells.append("-"); continue
                text = sql.replace("o{o}", f"o{outer}_{inner}").replace("i{i}", f"i{inner}")
                times, wrong = [], ""
                try:
                    for turn in range(3):
                        # Another text each time, so that no stored answer is measured (not for the JOIN without WHERE).
                        begin = time.monotonic()
                        found = ask(text + f" AND {turn + 1} = {turn + 1}" if " WHERE " in text else text, LIMIT)
                        times.append((time.monotonic() - begin) * 1000)
                        count = next(iter(found[0].values()))
                        if int(count) != right(outer, inner, kind):
                            wrong = f"*{count}/{right(outer, inner, kind)}"
                        if times[-1] > 10_000:
                            break
                    cells.append(f"{statistics.median(times):,.1f}{wrong}")
                except TimeoutError:
                    cells.append(f">{LIMIT} s"); stopped = True
                    process.kill(); process.wait(); process = start(red)
                except Exception as error:
                    detail = error.read().decode()[:160] if hasattr(error, "read") else str(error)[:160]
                    cells.append("refused"); print(f"  refused: {title}, {outer} x {inner}: {detail}")
            print(f"{title:24} {inner:8,} " + " ".join(f"{c:>14}" for c in cells) + f" {memory(process):6}", flush=True)
    for title, sql, look, back, kind in WRITES:
        for inner in INNER:
            cells, stopped = [], False
            for outer in OUTER:
                if stopped:
                    cells.append("-"); continue
                def text(part):
                    return part.replace("o{o}", f"o{outer}_{inner}").replace("i{i}", f"i{inner}")
                try:
                    begin = time.monotonic()
                    ask(text(sql), LIMIT)
                    took = (time.monotonic() - begin) * 1000
                    count, wanted = int(next(iter(ask(text(look))[0].values()))), right(outer, inner, kind)
                    cells.append(f"{took:,.1f}" + ("" if count == wanted else f"*{count}/{wanted}"))
                    if back:
                        ask(text(back))
                except TimeoutError:
                    cells.append(f">{LIMIT} s"); stopped = True
                    process.kill(); process.wait(); process = start(red)
                    if "target" in look:
                        ask("DELETE FROM target")
                except Exception as error:
                    detail = error.read().decode()[:160] if hasattr(error, "read") else str(error)[:160]
                    cells.append("refused"); print(f"  refused: {title}, {outer} x {inner}: {detail}")
            print(f"{title + ' (once)':24} {inner:8,} " + " ".join(f"{c:>14}" for c in cells) + f" {memory(process):6}", flush=True)
    process.kill(); process.wait()
print("END")
