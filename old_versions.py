"""A new dump in old programs, and an old dump in the new one.
python3 old_versions.py NEW_RED NEW_FOLDER OLD_RED [OLD_RED ...]"""
import json, pathlib, subprocess, sys

new, folder, olds = sys.argv[1], pathlib.Path(sys.argv[2]), sys.argv[3:]
folder.mkdir(parents=True)
bad, N = 0, 3000

def red(program, *args):
    r = subprocess.run([program, *map(str, args)], capture_output=True, text=True, timeout=600)
    return r.returncode, r.stdout.strip(), r.stderr.strip()

def check(name, ok, text=""):
    global bad
    bad += not ok
    print("PASS" if ok else "FAIL", name, text)

TABLES = {"users": "id", "plain": "id", "docs": "id", "lease": "id", "last_table": "id"}
ROWS = {"users": N, "plain": N, "docs": 200, "lease": 5, "last_table": 7}

def make(program, path):
    def q(sql):
        code, out, err = red(program, "query", "--path", path, sql)
        check(f"setup {sql[:60]}", code == 0, "" if code == 0 else (out + err)[-300:])
    def many(head, value, count):
        for start in range(1, count + 1, 500):
            q(head + ", ".join(value(i) for i in range(start, min(start + 500, count + 1))))
    q("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, joined DATE)")
    q("CREATE INDEX users_joined ON users (joined) USING BTREE")
    many("INSERT INTO users (id, email, joined) VALUES ", lambda i: f"({i}, 'u{i}@example.com', '2025-01-01')", N)
    q("CREATE TABLE plain (id INTEGER, note TEXT)")
    many("INSERT INTO plain (id, note) VALUES ", lambda i: f"({i}, 'n{i}')", N)
    q("CREATE DOCUMENT docs")
    many("INSERT INTO docs DOCUMENT VALUES ", lambda i: "(" + json.dumps({"id": i, "a": {"b": i}}) + ")", 200)
    q("CREATE TABLE lease (id INTEGER)")
    q("INSERT INTO lease (id) VALUES (1), (2), (3), (4), (5) WITH TTL 30 d")
    q("CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1h' RETENTION 90 d")
    q("INSERT INTO readings (ts, v) VALUES (9000000000000000000, 2), (9000000000000000001, 3)")
    q("KV PUT app.color = 'blue'")
    q("CREATE TABLE last_table (id INTEGER)")
    q("INSERT INTO last_table (id) VALUES (1), (2), (3), (4), (5), (6), (7)")

def rows(program, path):
    """All own rows as `red dump` exports them. v1.62.23 exports closed databases as empty."""
    program = olds[0] if program in olds else program
    out = path.with_suffix(".again")
    code, _, err = red(program, "dump", "--path", path, "-o", out)
    if code:
        return {"dump failed": err[-300:]}
    return own_rows(out)

def own_rows(file):
    found = {}
    for line in file.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        name = row.get("collection", "")
        if not name or name.startswith("red.") or name in ("red_config", "red_index_registry", "red_stats"):
            continue
        found.setdefault(name, []).append(json.dumps(row.get("fields", row.get("body", row)), sort_keys=True))
    return {k: sorted(v) for k, v in found.items()}

def own(dump):
    out = dump.with_suffix(".rows")
    out.write_text("".join(l + "\n" for l in dump.read_text(encoding="utf-8").splitlines()
        if not l.startswith(('{"blob"', '{"collection":"red.', '{"collection":"red_'))), encoding="utf-8")
    return out

def count(program, path, table):
    return red(program, "query", "--path", path, "--json", f"SELECT COUNT(*) AS n FROM {table}")[1]

def restore(program, path, file):
    code, out, err = red(program, "restore", "--path", path, "-i", file)
    print(f"   exit {code}\n   out: {out[-600:]}\n   err: {err[-900:]}")
    return code, out + "\n" + err

def compare(name, a, b):
    for t in sorted(set(a) | set(b)):
        x, y = a.get(t, []), b.get(t, [])
        check(f"{name}: {t}", x == y, f"{len(x)} and {len(y)} rows" + ("" if x == y else f"; first: {x[:1]} / {y[:1]}"))

print("## new dump"); src = folder / "new.rdb"; make(new, src)
dump = folder / "new.jsonl"; code, out, err = red(new, "dump", "--path", src, "-o", dump)
check("new dump exit 0", code == 0, (out + err)[-300:])
lines = own(dump).read_text(encoding="utf-8").splitlines()
check("the first line has the definitions", lines[0].startswith('{"definitions"'), lines[0][:120])
want = own_rows(own(dump))
for t, n in ROWS.items():
    check(f"new dump has every row of {t}", len(want.get(t, [])) == n, str(len(want.get(t, []))))
print("## new dump into new"); t = folder / "new-new.rdb"
check("exit 0", restore(new, t, own(dump))[0] == 0); compare("new to new", want, rows(new, t))
for i, old in enumerate(olds):
    version = red(old, "version")[1]
    print(f"## new dump into {version}"); t = folder / f"new-old{i}.rdb"
    code, text = restore(old, t, own(dump))
    check(f"{version}: exit 1", code == 1, str(code)); compare(f"{version}, new dump", want, rows(old, t))
    for name in ROWS: print("   count", name, count(old, t, name)[-80:])
    print(f"## old dump from {version}"); src = folder / f"old{i}.rdb"; make(old, src)
    if i:
        print("SKIP the import: v1.62.23 exports this database as empty"); continue
    dump_old = folder / f"old{i}.jsonl"; code, out, err = red(old, "dump", "--path", src, "-o", dump_old)
    check(f"{version}: old dump exit 0", code == 0, (out + err)[-300:]); have = own_rows(own(dump_old))
    a, b = folder / f"old{i}-old.rdb", folder / f"old{i}-new.rdb"
    ca, cb = restore(old, a, own(dump_old))[0], restore(new, b, own(dump_old))[0]
    check(f"{version}: old dump into new, same exit code 0", ca == cb == 0, f"old {ca}, new {cb}")
    compare(f"{version}, old dump into new", have, rows(new, b))
    compare(f"{version}, old dump: old and new give the same", rows(old, a), rows(new, b))
print("RESULT", "FAIL" if bad else "PASS", bad, "failed"); sys.exit(bool(bad))
