"""ab982.py MAIN SHIM HEAD: the first save after a load on a slow disk, beside writers, and killed (B-982).
Made-up data, loopback. Every flush takes 1.05 ms longer: about 900 flushes a second."""
import os, random, re, shutil, statistics, subprocess, sys, threading, time

lib = {"__name__": "lib"}
exec(compile(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "lib982.py")).read(), "lib982.py", "exec"), lib)
MAIN, SHIM, HEAD = map(os.path.abspath, sys.argv[1:4])
WORK, KILL = lib["WORK"], "/dev/shm/save982.kill"
ask, http, state = lib["ask"], lib["http"], lib["state"]
PROGRAMS = {"main": MAIN, "head": HEAD}


def one(sql):
    return next(iter(ask(sql)[0].values()))


def start(program, keep=False, delay=True):
    """A server on an empty folder, or on the folder that is there."""
    lib["RED"], lib["DELAY"] = PROGRAMS[program], "1050" if delay else "0"
    return lib["start"](keep)


def stop(process, pid):
    subprocess.run(["kill", "-9", str(pid)])
    process.wait()


def save(pid, writers):
    waits, stop_now, broken = [], threading.Event(), []

    def write(number):
        k = 0
        while not stop_now.is_set():
            table, key = ("small", number * 10_000_000 + k) if number % 2 else ("t", 5_000_000 + number * 10_000_000 + k)
            began = time.time()
            try:
                ask(f"INSERT INTO {table} (id, amount, name, note) VALUES ({key}, 1, 'w', 'w')")
            except BaseException as error:  # noqa: BLE001
                broken.append(repr(error))
                return
            waits.append((began, time.time() - began))
            k += 1

    threads = [threading.Thread(target=write, args=(n,)) for n in range(writers)]
    [t.start() for t in threads]
    if writers:
        time.sleep(3)
    before, began = state(pid), time.time()
    http("/checkpoint", {})
    ended = time.time()
    after = state(pid)
    stop_now.set()
    [t.join() for t in threads]
    if broken:
        raise SystemExit(f"a write failed: {broken[0]}")
    flushes = sum(after["counts"][k][3] - before["counts"][k][3] for k in after["counts"])
    inside = sorted(w for at, w in waits if at + w > began and at < ended)
    return ended - began, flushes, inside, len(waits), after["disk_mb"] - before["disk_mb"]


def speed():
    results = {}
    for turn in range(3):
        for program in (("main", "head"), ("head", "main"))[turn % 2]:
            for writers in (0, 4):
                process, pid = start(program)
                ask("CREATE TABLE small (id BIGINT PRIMARY KEY, amount BIGINT, name TEXT, note TEXT)")
                loaded = lib["load"]()
                wall, flushes, inside, wrote, mb = save(pid, writers)
                rows = int(one("SELECT COUNT(*) FROM t")) + int(one("SELECT COUNT(*) FROM small"))
                if rows != lib["ROWS"] + wrote:
                    raise SystemExit(f"WRONG: {rows} rows, {wrote} written beside the save")
                line = f"{program}, {writers} writers, turn {turn + 1}: load {loaded:.1f} s, first save {wall:.1f} s, {flushes} flushes, {mb:.0f} MB"
                if inside:
                    line += (f"; INSERTs during it: {len(inside)}, middle {statistics.median(inside) * 1000:.1f} ms, "
                             f"99% {inside[int(len(inside) * .99)] * 1000:.0f} ms, longest {inside[-1] * 1000:.0f} ms, "
                             f"next longest {', '.join(f'{w * 1000:.0f}' for w in inside[-6:-1][::-1])}")
                print(line, flush=True)
                results.setdefault((program, writers), []).append((wall, flushes, inside[-1] if inside else 0))
                stop(process, pid)
    print()
    for (program, writers), rows in sorted(results.items()):
        print(f"== {program}, {writers} writers: first save {statistics.median(r[0] for r in rows):.1f} s, "
              f"{statistics.median(r[1] for r in rows):.0f} flushes, longest INSERT {', '.join(f'{r[2] * 1000:.0f}' for r in rows)} ms", flush=True)


def scrub(program):
    copy = WORK + ".scrub"
    shutil.rmtree(copy, True)
    shutil.copytree(WORK, copy)
    text = subprocess.run([PROGRAMS[program], "scrub-paged", "--source", copy + "/a.rdb"], capture_output=True, text=True)
    shutil.rmtree(copy, True)
    found = re.search(r"(\d+) findings\. Auxiliary assets verified: (\w+); unclassified pages: (\d+)", text.stdout)
    return found.groups() if found else ("?", (text.stdout + text.stderr)[:300], "?")


def right(rows, total, where):
    for sql, wanted in ((f"SELECT COUNT(*) FROM t", rows), ("SELECT SUM(amount) FROM t", total),
                        ("SELECT SUM(amount) FROM t WHERE note <> 'x'", total)):
        found = int(float(one(sql)))
        if found != wanted:
            raise SystemExit(f"WRONG after {where}: {sql} = {found}, not {wanted}")
    for i in random.sample(range(1, rows + 1), 20):
        found = ask(f"SELECT amount FROM t WHERE id = {i}")
        if len(found) != 1 or int(found[0]["amount"]) != i * 7919 % 100003:
            raise SystemExit(f"WRONG after {where}: id {i} = {found}")
    if ask(f"SELECT amount FROM t WHERE id = {rows + 77}"):
        raise SystemExit(f"WRONG after {where}: a missing id is found")


def plan():
    return str(ask("EXPLAIN ANALYZE SELECT SUM(amount) FROM t")[0].get("table_scan"))


def kills(program, rounds):
    rows = lib["ROWS"] = 200_000
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    base = WORK + ".base"
    shutil.rmtree(base, True)
    process, pid = start(program, delay=False)
    lib["load"]()
    http("/checkpoint", {})
    ask("DROP TABLE t")
    for _ in range(2):
        http("/checkpoint", {})
    lib["load"]()
    stop(process, pid)
    shutil.copytree(WORK, base)

    def again():
        shutil.rmtree(WORK, True)
        shutil.copytree(base, WORK)
        return start(program, keep=True, delay=False)

    process, pid = again()
    before = state(pid)
    http("/checkpoint", {})
    after = state(pid)
    calls = sum(after["counts"][k][0] + after["counts"][k][3] - before["counts"][k][0] - before["counts"][k][3] for k in after["counts"])
    print(f"{program}: {rows} rows, first save {calls} writes and flushes, plan after it: {plan()}", flush=True)
    right(rows, total, "a whole save")
    stop(process, pid)
    print(f"   offline check after a whole save: findings, assets, unowned pages = {scrub(program)}", flush=True)
    died, plans, lost, chance = 0, {}, [], random.Random(982)
    for turn in range(rounds):
        # Half of the kills anywhere in the save, half near its end, where the column blocks are written.
        at = chance.randint(1, calls) if turn % 2 else chance.randint(max(1, calls - 260), calls)
        process, pid = again()
        with open(KILL + ".tmp", "w") as f:
            f.write(str(at))
        os.rename(KILL + ".tmp", KILL)
        while os.path.exists(KILL):
            time.sleep(.02)
        try:
            http("/checkpoint", {})
            stop(process, pid)
        except Exception:  # noqa: BLE001
            died += 1
            process.wait()
        process, pid = start(program, keep=True, delay=False)
        was = plan()
        plans[was] = plans.get(was, 0) + 1
        right(rows, total, f"a kill at call {at}")
        http("/checkpoint", {})
        if plan() != "columnar":
            print(f"   after a kill at call {at} and another save the plan is {plan()}")
        right(rows, total, f"a kill at call {at} and another save")
        ask(f"INSERT INTO t (id, amount, name, note) VALUES ({rows + 5}, 5, 'x', 'y')")
        http("/checkpoint", {})
        if int(float(one("SELECT SUM(amount) FROM t"))) != total + 5:
            raise SystemExit("WRONG after a later INSERT")
        stop(process, pid)
        findings, assets, unowned = scrub(program)
        if findings != "0" or assets != "true":
            raise SystemExit(f"WRONG: offline check after a kill at call {at}: {findings}, {assets}, {unowned}")
        lost.append(int(unowned))
    print(f"{program}: {rounds} rounds, {died} killed inside the save, all answers right. Plan right after the restart: {plans}. "
          f"Unowned pages in the file: middle {statistics.median(lost)}, most {max(lost)}, in {sum(1 for n in lost if n)} rounds", flush=True)




def put(folder, at):
    shutil.rmtree(at, True)
    shutil.copytree(folder, at)


def fresh(program, before):
    """A folder whose next save writes column blocks into free pages."""
    process, pid = start(program, delay=False)
    if before:
        lib["load"]()
        http("/checkpoint", {})
        ask("DROP TABLE t")
        for _ in range(2):
            http("/checkpoint", {})
    lib["load"]()
    stop(process, pid)


def twice(program, before, part):
    """Is every kill in the same save paid with new pages (B-1000)? `part`: how far into the save the kill comes."""
    rows = lib["ROWS"] = 200_000
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    fresh(program, before)
    lost, sizes, points = [], [], []
    for _ in range(5):
        # A copy shows how many calls the save has and what is lost until now.
        put(WORK, WORK + ".killed")
        process, pid = start(program, keep=True, delay=False)
        a = state(pid)["counts"]
        http("/checkpoint", {})
        b = state(pid)["counts"]
        calls = sum(b[k][0] + b[k][3] - a[k][0] - a[k][3] for k in b)
        right(rows, total, f"{len(lost)} kills and a save")
        ask(f"INSERT INTO t (id, amount, name, note) VALUES ({rows + 5}, 5, 'x', 'y')")
        http("/checkpoint", {})
        stop(process, pid)
        findings, assets, unowned = scrub(program)
        if findings != "0" or assets != "true":
            raise SystemExit(f"WRONG: offline check: {findings}, {assets}, {unowned}")
        lost.append(int(unowned))
        points.append(f'{int(calls * part)} of {calls}')
        sizes.append(round(os.path.getsize(WORK + "/a.rdb") / 1e6))
        put(WORK + ".killed", WORK)
        process, pid = start(program, keep=True, delay=False)
        with open(KILL + ".tmp", "w") as f:
            f.write(str(max(1, int(calls * part))))
        os.rename(KILL + ".tmp", KILL)
        while os.path.exists(KILL):
            time.sleep(.02)
        try:
            http("/checkpoint", {})
            print("   this save was not killed")
            stop(process, pid)
        except Exception:  # noqa: BLE001
            process.wait()
    print(f"{program}, {'after a dropped table' if before else 'a new file'}, kill at {part}: pages without owner after 0 to 4 kills: {lost}, "
          f"file {sizes} MB, calls {points}", flush=True)




def kill_in_save(program, at):
    process, pid = start(program, keep=True, delay=False)
    with open(KILL + ".tmp", "w") as f:
        f.write(str(max(1, at)))
    os.rename(KILL + ".tmp", KILL)
    while os.path.exists(KILL):
        time.sleep(.02)
    try:
        http("/checkpoint", {})
        stop(process, pid)
        return False
    except Exception:  # noqa: BLE001
        process.wait()
        return True


def tool(program, *words):
    out = subprocess.run([PROGRAMS[program], *words, "--json"], capture_output=True, text=True)
    text = (out.stdout + out.stderr).strip()
    print(f"      {program} {words[0]}: exit {out.returncode}, {text[:330]}", flush=True)
    return out.returncode, text


def calls_of(program):
    put(WORK, WORK + ".killed")
    process, pid = start(program, keep=True, delay=False)
    a = state(pid)["counts"]
    http("/checkpoint", {})
    b = state(pid)["counts"]
    stop(process, pid)
    put(WORK + ".killed", WORK)
    return sum(b[k][0] + b[k][3] - a[k][0] - a[k][3] for k in b)


def old_file():
    """A file with pages that v1.62.27 lost: the new program starts, saves, and recovers it."""
    rows = lib["ROWS"] = 200_000
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    fresh("main", True)
    for part in (.95, .9, .97):
        print("   main killed:", kill_in_save("main", int(calls_of("main") * part)), flush=True)
    put(WORK, WORK + ".old")
    process, pid = start("head", keep=True, delay=False)
    right(rows, total, "three kills of main, opened by head")
    http("/checkpoint", {})
    right(rows, total, "three kills of main, a save of head")
    print("   plan:", plan(), flush=True)
    process.terminate(), subprocess.run(["kill", "-TERM", str(pid)])
    process.wait()
    print("   offline check: findings, assets, unowned pages =", scrub("head"), flush=True)
    bad, answers = [], {}
    for program in ("main", "head"):
        for source, name in ((WORK + ".old", "killed"), (WORK, "saved")):
            for command in ("recover-paged-wal", "salvage-paged-indexes", "salvage-paged-collections"):
                copy, to = WORK + ".source", WORK + ".to"
                put(source, copy)
                shutil.rmtree(to, True)
                print("     ", name)
                code, text = tool(program, command, "--source", copy + "/a.rdb", "--destination-dir", to)
                answers[program, name, command] = code
                if program == "head" and code and not answers["main", name, command]:
                    bad.append((name, command))
                if program == "head" and "unclassified" in text:
                    bad.append((name, command))
    if bad:
        raise SystemExit(f"WRONG: refused {bad}")
    damaged()


def damaged():
    """One damaged index page in a file with pages that v1.62.27 lost: main refuses, the new program must not (B-1021)."""
    rows = lib["ROWS"]
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    copy, to, chance, seen, done = WORK + ".source", WORK + ".to", random.Random(1021), {}, 0

    def salvage(program):
        shutil.rmtree(to, True)
        out = subprocess.run([PROGRAMS[program], "salvage-paged-indexes", "--source", copy + "/a.rdb", "--destination-dir", to, "--json"], capture_output=True, text=True)
        return out.returncode, (out.stdout + out.stderr).strip()

    put(WORK, copy)
    blocks = os.path.getsize(copy + "/a.rdb") // 4096
    for block in chance.sample(range(16, blocks), min(700, blocks - 16)):
        def flip():
            with open(copy + "/a.rdb", "r+b") as f:
                f.seek(block * 4096 + 2000)
                byte = f.read(1)
                f.seek(block * 4096 + 2000)
                f.write(bytes([byte[0] ^ 255]))
        flip()
        code, text = salvage("main")
        reason = "accepted" if not code else re.sub("[0-9]+", "#", text)[-90:]
        seen[reason] = seen.get(reason, 0) + 1
        if "unclassified" in text:
            code, text = salvage("head")
            print(f"   block {block}: main refuses (unclassified pages); head: exit {code}, {text[:420]}", flush=True)
            if code:
                raise SystemExit("WRONG: head refuses too")
            files = [f for f in os.listdir(to) if f.endswith(".rdb")] or os.listdir(to)
            print("   in the new folder:", {f: os.path.getsize(os.path.join(to, f)) for f in os.listdir(to)}, flush=True)
            put(WORK, WORK + ".keep")
            shutil.rmtree(WORK, True)
            shutil.copytree(to, WORK)
            if files[0] != "a.rdb":
                os.rename(os.path.join(WORK, files[0]), WORK + "/a.rdb")
            process, pid = start("head", keep=True, delay=False)
            right(rows, total, "the recovery of a damaged index")
            http("/checkpoint", {})
            right(rows, total, "the recovery of a damaged index and a save")
            stop(process, pid)
            print("   the recovered file: all answers right, offline check", scrub("head"), flush=True)
            put(WORK + ".keep", WORK)
            done += 1
        flip()
        if done == 3:
            break
    print("   answers of main:", seen, flush=True)
    if not done:
        print("   NOT TESTED: no damaged page made main refuse", flush=True)


def back():
    """The old program opens what a kill of the new one left behind."""
    rows = lib["ROWS"] = 200_000
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    fresh("head", True)
    calls = calls_of("head")
    put(WORK, WORK + ".new")
    for before_end in (1, 3, 5, 8, 12, 16, 20, 25, 30, 40, 60, 100):
        put(WORK + ".new", WORK)
        died = kill_in_save("head", calls - before_end)
        try:
            process, pid = start("main", keep=True, delay=False)
            right(rows, total, "going back")
            for k in range(3):
                ask(f"INSERT INTO t (id, amount, name, note) VALUES ({rows + 5 + k}, 0, 'x', 'y')")
                http("/checkpoint", {})
            if int(float(one("SELECT SUM(amount) FROM t"))) != total:
                raise SystemExit("WRONG sum after going back")
            stop(process, pid)
            print(f"   back to main after a kill {before_end} calls before the end ({died}): right, {scrub('main')}", flush=True)
        except SystemExit as error:
            print(f"   BACK FAILED {before_end} calls before the end: {error}", flush=True)
            subprocess.run(["sudo", "pkill", "-9", "-f", "a.rdb"])
            time.sleep(1)



def files():
    return {f: os.path.getsize(os.path.join(WORK, f)) for f in sorted(os.listdir(WORK)) if f != "log"}


def try_start(program, rows, total):
    try:
        process, pid = start(program, keep=True, delay=False)
    except SystemExit as error:
        lines = [l for l in re.sub(r"\x1b\[[0-9;]*m", "", str(error)).splitlines() if "failed" in l]
        subprocess.run(["sudo", "pkill", "-9", "-f", "a.rdb"])
        time.sleep(.5)
        return "DOES NOT START: " + (lines[-1][:200] if lines else str(error)[-300:])
    try:
        right(rows, total, "a kill")
        return "right"
    except SystemExit as error:
        return str(error)[:200]
    finally:
        stop(process, pid)


def own(maker, rounds, openers):
    """Kill `maker` at the last calls of a save. Who opens what is left, at once and after `maker` ran and stopped once?"""
    rows = lib["ROWS"] = 200_000
    total = sum(i * 7919 % 100003 for i in range(1, rows + 1))
    fresh(maker, True)
    calls = calls_of(maker)
    put(WORK, WORK + ".new")
    seen, bad, bad_later, kills_inside, short = {}, {}, {}, 0, 0
    for turn in range(rounds):
        for before_end in list(range(0, 13)) + [16, 25, 60]:
            put(WORK + ".new", WORK)
            kills_inside += kill_in_save(maker, calls - before_end)
            put(WORK, WORK + ".left")
            log = files().get("a.rdb-uwal")
            short += log is not None and log < 16
            for program in openers:
                put(WORK + ".left", WORK)
                found = try_start(program, rows, total)
                if found != "right":
                    bad.setdefault(program, []).append((before_end, log, found[-90:]))
            put(WORK + ".left", WORK)
            process, pid = start(maker, keep=True, delay=False)
            right(rows, total, "a kill")
            subprocess.run(["kill", "-TERM", str(pid)])
            process.wait()
            put(WORK, WORK + ".clean")
            for program in openers:
                put(WORK + ".clean", WORK)
                found = try_start(program, rows, total)
                if found != "right":
                    bad_later.setdefault(program, []).append((before_end, log, found[-90:]))
    print(f"{maker} killed {rounds * 16} times, {kills_inside} inside the save; log shorter than its header after {short} of them", flush=True)
    for program in openers:
        print(f"   {program} opens it at once: {rounds * 16 - len(bad.get(program, []))} right, not {bad.get(program, [])}", flush=True)
        print(f"   {program} after {maker} ran and stopped once: {rounds * 16 - len(bad_later.get(program, []))} right, not {bad_later.get(program, [])}", flush=True)


PROGRAMS.update({name: os.path.abspath("./red-" + name) for name in ("v27", "v28", "v29")})
own("head", 3, ["main", "v27", "v28", "v29", "head"])
own("v29", 2, ["v27", "v28", "v29"])
print("END", flush=True)
