# corpus.py ROOT OUT: every string of the repository (tests, sources, docs) and passwords and keys in every kind of statement, one JSON string per line.
import itertools, json, os, re, sys
out = set(); files = 0
for root, dirs, names in os.walk(sys.argv[1]):
    dirs[:] = [d for d in dirs if d not in (".git", "target", "node_modules")]
    for name in names:
        ext = name.rsplit(".", 1)[-1]
        if ext not in ("rs", "md", "mdx", "sql", "py", "ts", "js", "go", "yml", "yaml", "slt", "test"): continue
        try: text = open(os.path.join(root, name), encoding="utf-8").read()
        except UnicodeDecodeError: continue
        files += 1; found = []
        if ext == "rs":
            found += [m[1] for m in re.finditer(r'r#+"(.*?)"#+', text, re.S)]
            found += [re.sub(r"\\\n\s*", "", m[1]).replace('\\"', '"').replace("\\n", "\n").replace("\\t", "\t").replace("\\\\", "\\") for m in re.finditer(r'"((?:[^"\\]|\\.)*)"', text, re.S)]
        else:
            found += [m[1] for m in re.finditer(r"```\w*\n(.*?)```", text, re.S)] + [m[1] for m in re.finditer(r"`([^`\n]+)`", text)] + text.split("\n")
        for f in found: out.add(f); out.update(p.strip() for p in f.split(";"))
own = len(out); X = "made-up-value"
kinds = ["INSERT INTO t (a, b) VALUES (1, {})", "UPDATE t SET a = {} WHERE b = 1", "DELETE FROM t WHERE a = {}", "SELECT * FROM t WHERE a = {}", "WITH x AS (SELECT {} AS a) INSERT INTO t SELECT a FROM x", "EXPLAIN SELECT {}", "MERGE INTO t USING s ON t.a = {} WHEN MATCHED THEN DELETE",
    "INSERT INTO d DOCUMENT VALUES ({{\"a\": {}}})", "KV PUT k = {}", "QUEUE PUSH q {}", "SET CONFIG a.b = {}", "SET SECRET a = {}", "VAULT PUT v.k = {}", "CREATE USER u PASSWORD {} ROLE read", "ALTER USER u PASSWORD {}", "CREATE USER a.u PASSWORD {} ROLE admin", "ALTER USER u SET ROLE {}", "CREATE API KEY k FOR u {}", "GRANT SELECT ON t TO {}",
    "CREATE TABLE t (user TEXT, password TEXT DEFAULT {})", "CREATE POLICY p ON t USING (a = {})", "BEGIN; INSERT INTO t VALUES ({}); COMMIT", "ASK {}", "CREATE VIEW v AS SELECT {} AS a", "SELECT a FROM t WITHIN TENANT 'x' WHERE a = {}", "{}"]
values = ["'%s'" % X, "PASSWORD('%s')" % X, "password ('%s')" % X, "PaSsWoRd/* c */('%s')" % X, "PASSWORD -- c\n('%s')" % X, "VERIFY_PASSWORD(pw, '%s')" % X, "SECRET('%s')" % X, "secret /**/ ('%s')" % X, "$secret.a", "$vault.a", "VAULT('%s')" % X, "'password'", "'passwor'", "'secre'", "'vaul'", "password", "'ſecret'", "'é password é'",
    "'%s'" % ("p" * 3000), "PASSWORD('%s')" % ("é" * 1500), "'%s secret'" % ("s" * 3000), "'%s user create password'" % ("v" * 3000), "'user' || 'create'", "'pass' || 'word'"]
before = ["", "  ", "/* c */ ", "-- c\n", "EXPLAIN ", "EXPLAIN ANALYZE ", "\n\t"]
for b, k, v in itertools.product(before, kinds, values):
    if len(v) > 500 and b: continue
    s = b + k.format(v); out.update((s, s.upper()) if len(v) > 500 else (s, s.lower(), s.upper(), s.swapcase()))
for s in sorted(out)[::7]:   # cut at the limit of the slow log: long statements with the word before, across and after it
    for n in (2030, 2040, 2046, 2100): out.add("INSERT INTO t (a) VALUES ('" + "x" * (n - len(s) % 40) + "') " + s[:200])
with open(sys.argv[2], "w", encoding="utf-8", newline="\n") as f: [f.write(json.dumps(s, ensure_ascii=False) + "\n") for s in sorted(out)]
print("files", files, "strings of the repository", own, "all", len(out))
