#!/usr/bin/env python3
"""Starts databases that an earlier crash check has kept, with several builds of the server.

A build named `without-…` has to refuse at least one of them, and a build named `with-…` has to start all
of them. The rows have to be whole, also over the indexes and after a checkpoint, a kill and one more
start, and builds that start the same folder have to find the same rows.
"""
import argparse, collections, hashlib, importlib.util, json, os, pathlib, shutil, sys, types

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
sys.modules["crash"] = crash
spec.loader.exec_module(crash)


def look(line):
    """The rows of a database and what is wrong with them."""
    wrong = []
    items = crash.must(line, "SELECT * FROM item ORDER BY id")
    rows = crash.must(line, "SELECT id, owner, ver, v, note FROM item")
    checks = None
    if not line.run("SELECT chk FROM item LIMIT 1").error:
        checks = {int(key): int(chk) for key, chk in crash.must(line, "SELECT id, chk FROM item")}
    keys = [int(row[0]) for row in rows]
    if len(set(keys)) != len(keys) or len(items) != len(rows):
        wrong.append(f"{len(rows)} rows, {len(set(keys))} keys, {len(items)} rows with an order")
    owners, values = collections.Counter(), collections.Counter()
    for key, owner, ver, v, note in rows:
        key, owner, ver, v = int(key), int(owner), int(ver), int(v)
        owners[owner] += 1
        values[v] += 1
        if checks is not None and checks.get(key) != crash.checksum(key, ver, v):
            wrong.append(f"row {key}: ver {ver}, v {v}, chk {checks.get(key)}")
        if not note.startswith(f"n{key}/"):
            wrong.append(f"row {key}: note {note[:40]}")
    for owner in owners:
        found = {int(row[0]) for row in crash.must(line, f"SELECT id FROM item WHERE owner = {owner}")}
        if len(found) != owners[owner]:
            wrong.append(f"owner {owner}: {len(found)} rows over the index, {owners[owner]} in the table")
    for v in list(values)[::25]:
        found = len(crash.must(line, f"SELECT id FROM item WHERE v = {v}"))
        if found != values[v]:
            wrong.append(f"v {v}: {found} rows over the index, {values[v]} in the table")
    for key in keys[::max(1, len(keys) // 300)]:
        if len(crash.must(line, f"SELECT ver FROM item WHERE id = {key}")) != 1:
            wrong.append(f"id {key} isn't found by its key")
    state = [sorted(map(tuple, rows))]
    if not line.run("SELECT id FROM hot LIMIT 1").error:
        balances = {int(k): int(b) for k, b in crash.must(line, "SELECT id, balance FROM hot")}
        want = {k: crash.START_BALANCE for k in range(crash.HOT)}
        ledger = crash.must(line, "SELECT id, src, dst, amount FROM ledger")
        for _, src, dst, amount in ledger:
            want[int(src)] -= int(amount)
            want[int(dst)] += int(amount)
        if balances != want:
            wrong.append(f"balances {balances} don't fit the {len(ledger)} transfers")
        state += [sorted(balances.items()), sorted(map(tuple, ledger)),
                  sorted(map(tuple, crash.must(line, "SELECT id, n FROM counter"))),
                  sorted(map(tuple, crash.must(line, "SELECT id, code, client FROM claim")))]
    if not line.run("SELECT content FROM zeros LIMIT 1").error:
        state.append(sorted(map(tuple, crash.must(line, "SELECT content FROM zeros"))))
    return len(rows), hashlib.sha256(json.dumps(state).encode()).hexdigest()[:12], wrong


def one(kept, name, binary, work):
    """(result, what was found) of one folder with one build."""
    login = "login" in str(kept)
    logs = work / "logs"
    logs.mkdir(parents=True)
    options = types.SimpleNamespace(binary=str(binary), env=[], preload=None)
    server = crash.Server(options, work / "unused", logs, login=login)
    server.folder = work / "db"
    shutil.copytree(kept, server.folder)
    if login:       # …/run-login-1/db0/server and …/run-login-1/logs0/server.cert
        shutil.copy(kept.parent.parent / kept.parent.name.replace("db", "logs") / "server.cert", logs / "server.cert")
    try:
        try:
            server.launch()
            line = server.wait_ready()
        except RuntimeError as error:
            text = crash.COLOR.sub("", str(error))
            why = [l for l in text.split("\n") if "rror" in l or "invalid" in l or "refuse" in l]
            return "refused", " ".join(why)[-330:] or text[-330:]
        count, state, wrong = look(line)
        crash.must(line, "INSERT INTO item (id, owner, ver, v, note" + (", chk" if (work / "db").exists() and "cuts" not in str(kept) else "")
                   + ") VALUES (900000001, 0, 1, 1, 'n900000001/1/'" + ("" if "cuts" in str(kept) else f", {crash.checksum(900000001, 1, 1)}") + ")")
        status, text = crash.Http(server.http, server.token).post("/checkpoint", {})
        if status != 200:
            wrong.append(f"checkpoint: {status} {text[:200]}")
        line.close()
        server.end()
        server.launch()
        line = server.wait_ready()
        crash.must(line, "DELETE FROM item WHERE id = 900000001")
        again = look(line)
        wrong += again[2]
        if again[:2] != (count, state):
            wrong.append(f"after a checkpoint and a kill: {again[:2]}, before {(count, state)}")
        return ("rows wrong" if wrong else "ok"), f"{count} rows {state} " + "; ".join(wrong)[:600]
    except (RuntimeError, crash.Lost) as error:
        return "stopped", str(error)[-500:]
    finally:
        server.end()
        shutil.rmtree(work / "db", ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kept", required=True)
    parser.add_argument("--dir", default="out")
    parser.add_argument("builds", nargs="+", help="name=path of a server")
    options = parser.parse_args()
    kept = sorted(path.parent for path in pathlib.Path(options.kept).resolve().rglob("data.rdb")
                  if path.parent.name in ("server", "db"))
    table, bad = {}, []
    for number, folder in enumerate(kept):
        found = {}
        for build in options.builds:
            name, path = build.split("=", 1)
            work = pathlib.Path(options.dir).resolve() / f"{number}-{name}"
            found[name] = result, text = one(folder, name, pathlib.Path(path).resolve(), work)
            print(f"{folder.relative_to(pathlib.Path(options.kept).resolve())} | {name} | {result} | {text}", flush=True)
            table.setdefault(name, collections.Counter())[result] += 1
            if result != "ok" and not (name.startswith("without") and result == "refused"):
                bad.append(f"{folder.name} {name}: {result}")
        states = {text.split()[2] for result, text in found.values() if result == "ok"}
        if len(states) > 1:
            bad.append(f"{folder}: the builds find different rows: {states}")
    print("TABLE", len(kept), "folders", {name: dict(counts) for name, counts in table.items()})
    for name, counts in table.items():
        if name.startswith("without") and not counts["refused"]:
            bad.append(f"{name} refuses none of them: these folders prove nothing about it")
    print("PROBLEMS", bad)
    sys.exit(1 if bad or not kept else 0)


if __name__ == "__main__":
    main()
