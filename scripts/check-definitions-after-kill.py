#!/usr/bin/env python3
"""Are definitions of one session still there after a kill, if another session had a transaction open?

  check-definitions-after-kill.py --binary path/to/red [--kills 5]

The first session opens a transaction and writes. A second one then makes definitions and gets an
answer to each. The first one commits, and the server is killed. After the start the definitions of the
second session have to be there. The case "no transaction" is the control.

The definitions are one record. A plain CREATE writes it as a new row, and a start takes the newest row,
so an old record behind it does no harm. ALTER TABLE and a CREATE TREE between BEGIN and COMMIT change
the row in its place: there an old record wins if it is written last.
"""
import argparse, collections, importlib.util, itertools, json, pathlib, random, shutil, sys

spec = importlib.util.spec_from_file_location("crash_safety", pathlib.Path(__file__).with_name("check-crash-safety.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

WRITES = {
    "TREE INSERT": "TREE INSERT INTO g.oak PARENT {root} LABEL 'n{n}' POSITION LAST",
    "CREATE TREE": "CREATE TREE own{n} IN g ROOT LABEL 'own{n}' MAX_CHILDREN 5",
    "document, new collection": "INSERT INTO new_documents{n} DOCUMENT VALUES ({{\"a\": 1}})",
    "key, new collection": "INSERT INTO new_keys{n} KV (key, value) VALUES ('a', 1)",
    "row": "INSERT INTO plain (id) VALUES ({n})",
}
TABLE = "CREATE TABLE made (id INTEGER PRIMARY KEY, word TEXT NOT NULL)"
ALTER = "ALTER TABLE old ADD COLUMN extra INTEGER NOT NULL DEFAULT 7"
TREE = "CREATE TREE elm IN g ROOT LABEL 'elmroot' MAX_CHILDREN 5"
OTHERS = {"three definitions": (TABLE, ALTER, TREE), "ALTER TABLE": (ALTER,), "CREATE TREE": (TREE,),
          "CREATE TREE in a transaction": ("BEGIN", TREE, "COMMIT")}


def refused(line, sql):
    return bool(line.run(sql).error)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--kills", type=int, default=5, help="for each kind of write")
    parser.add_argument("--dir", default="crash-safety")
    parser.add_argument("--env", action="append", default=[])
    options = parser.parse_args()
    options.preload, options.binary = None, str(pathlib.Path(options.binary).resolve())
    work = pathlib.Path(options.dir).resolve() / f"run-definitions-{random.SystemRandom().randrange(1 << 31)}"
    found, n, controls = collections.defaultdict(collections.Counter), 0, 0
    for transaction in (True, False):
        for (kind, sql), (other, texts) in itertools.product(WRITES.items(), OTHERS.items()):
            for turn in range(options.kills if transaction else 1):
                n += 1
                name = f"{kind if transaction else 'no transaction, ' + kind} | {other}"
                folder, logs = work / f"db{n}", work / f"logs{n}"
                logs.mkdir(parents=True)
                server = base.Server(options, folder, logs)
                server.launch()
                one = server.wait_ready()
                two = base.Pg(server.pg)
                for text in ("CREATE TABLE plain (id INTEGER PRIMARY KEY)", "CREATE TABLE old (id INTEGER PRIMARY KEY)",
                             "CREATE GRAPH g", "CREATE TREE oak IN g ROOT LABEL 'root' MAX_CHILDREN 5"):
                    base.must(one, text)
                root = base.must(one, "SELECT rid FROM g WHERE label = 'root'")[0][0]
                if transaction:
                    base.must(one, "BEGIN")
                answer = one.run(sql.format(root=root, n=n))
                if answer.error:
                    found[name][f"the write is refused: {answer.error[:120]}"] += 1
                    server.end()
                    continue
                for text in texts:
                    base.must(two, text)
                if transaction:
                    base.must(one, "COMMIT")
                server.end()
                server.launch()
                line = server.wait_ready()
                lost = []
                if TABLE in texts:
                    if not refused(line, "INSERT INTO made (id) VALUES (1)"):
                        lost.append("NOT NULL of the new table")
                    base.must(line, "INSERT INTO made (id, word) VALUES (2, 'a')")
                    if not refused(line, "INSERT INTO made (id, word) VALUES (2, 'b')"):
                        lost.append("PRIMARY KEY of the new table")
                if ALTER in texts:
                    line.run("INSERT INTO old (id) VALUES (1)")
                    answer = line.run("SELECT extra FROM old WHERE id = 1")
                    if answer.error or [str(row[0]) for row in answer.rows] != ["7"]:
                        lost.append("the added column")
                if TREE in texts and refused(line, "TREE VALIDATE g.elm"):
                    lost.append("the new tree")
                found[name][", ".join(lost) or "all there"] += 1
                controls += bool(lost) and not transaction
                server.end()
                if not lost or turn:
                    shutil.rmtree(folder, ignore_errors=True)
                print(f"{name}: {', '.join(lost) or 'all there'}", flush=True)
    result = {name: dict(what) for name, what in found.items()}
    print(json.dumps(result, indent=1))
    (work / "result.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    if controls:
        print("The control lost something too, so this is not about transactions.")
    sys.exit(1 if any(set(what) != {"all there"} for what in found.values()) else 0)


if __name__ == "__main__":
    main()
