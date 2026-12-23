"""B-418: does every condition give the same answer everywhere?  python b418_probe.py RED.exe [--all]
Each condition runs over the same rows in a plain WHERE, (NOT) EXISTS, CASE in SELECT and UPDATE, CHECK, IN (SELECT), a JOIN and HAVING.
The expected answer is worked out here in Python, not by the database. Loopback only, data in memory."""
# Copy of Worker #4's b418_probe.py for the gate; the folder of the server changed, and an OR gets parentheses after an AND.
import json, os, re, subprocess, sys, time, urllib.error, urllib.request
sys.stdout.reconfigure(encoding="utf-8")
EXE, ALL = sys.argv[1], "--all" in sys.argv; U = "http://127.0.0.1:15875"
ROWS = [(1, "boss@example.com", 5, "boss%"), (2, "alice@example.com", 7, "%x%"), (3, "Boss@Example.com", None, "zz"), (4, None, 9, "a"), (5, "a_b%c", 0, r"a\_b%"), (6, "", 7, ""), (7, "axb%c", 1, "é%"), (8, "élan", 2, "é%")]
def like(v, p, i=False, esc=True):
    if v is None or p is None: return None
    out, k = "", 0
    while k < len(p):
        c = p[k]
        if c == "%": out += ".*"
        elif c == "_": out += "."
        elif c == "\\" and esc and k + 1 < len(p): k += 1; out += re.escape(p[k])
        else: out += re.escape(c)
        k += 1
    return re.fullmatch(out, v, re.S | (re.I if i else 0)) is not None
def plain(v, p): return like(v, p, False, False)  # in LIKE a backslash is an ordinary character, in ILIKE it escapes
def N(x): return None if x is None else not x
def t3(f): return lambda n, e, k, p: None if e is None else f(e)
def k3(f): return lambda n, e, k, p: None if k is None else f(k)
C = [("t.email LIKE 'boss%'", lambda n, e, k, p: plain(e, "boss%")), ("t.email LIKE '%@example.com'", lambda n, e, k, p: plain(e, "%@example.com")), ("t.email LIKE '%a%c%'", lambda n, e, k, p: plain(e, "%a%c%")),
 ("t.email LIKE 'a_b%'", lambda n, e, k, p: plain(e, "a_b%")), (r"t.email LIKE 'a\_b%'", lambda n, e, k, p: plain(e, r"a\_b%")), ("t.email LIKE ''", lambda n, e, k, p: plain(e, "")), ("t.email LIKE '_lan'", lambda n, e, k, p: plain(e, "_lan")), ("t.email LIKE '%'", lambda n, e, k, p: plain(e, "%")),
 ("t.email LIKE NULL", lambda n, e, k, p: None), ("t.email LIKE t.pat", lambda n, e, k, p: plain(e, p)), ("LOWER(t.email) LIKE 'boss%'", lambda n, e, k, p: plain(e and e.lower(), "boss%")), ("NOT (LOWER(t.email) LIKE 'boss%')", lambda n, e, k, p: N(plain(e and e.lower(), "boss%"))), ("LOWER(t.email) NOT LIKE 'boss%'", lambda n, e, k, p: N(plain(e and e.lower(), "boss%"))), ("t.email NOT LIKE 'boss%'", lambda n, e, k, p: N(plain(e, "boss%"))), ("NOT (t.email LIKE 'boss%')", lambda n, e, k, p: N(plain(e, "boss%"))),
 ("t.email LIKE 'boss%' OR t.num = 7", lambda n, e, k, p: True if plain(e, "boss%") or k == 7 else (None if e is None or k is None else False)), ("t.num LIKE '7%'", None), ("t.num ILIKE '7%'", None), ("t.num STARTS WITH '7'", None), ("t.num ENDS WITH '7'", None), ("t.num CONTAINS '7'", None), (r"t.email LIKE '%b\_%'", lambda n, e, k, p: plain(e, r"%b\_%")), (r"t.email LIKE '%\%%'", lambda n, e, k, p: plain(e, r"%\%%")), ("t.email LIKE 'a_b%c'", lambda n, e, k, p: plain(e, "a_b%c")),
 ("t.email ILIKE 'boss%'", lambda n, e, k, p: like(e, "boss%", True)), ("t.email NOT ILIKE 'boss%'", lambda n, e, k, p: N(like(e, "boss%", True))),
 ("t.email STARTS WITH 'boss'", t3(lambda e: e.startswith("boss"))), ("t.email ENDS WITH '.com'", t3(lambda e: e.endswith(".com"))), ("NOT (t.email ENDS WITH '.com')", t3(lambda e: not e.endswith(".com"))), ("t.email CONTAINS 'oss'", t3(lambda e: "oss" in e)),
 ("STARTS_WITH(t.email, 'boss')", t3(lambda e: e.startswith("boss"))), ("REGEXP_LIKE(t.email, '^boss')", t3(lambda e: e.startswith("boss"))), ("t.email ~ '^boss'", t3(lambda e: e.startswith("boss"))), ("t.email ~* '^boss'", t3(lambda e: e.lower().startswith("boss"))), ("t.email !~ '^boss'", t3(lambda e: not e.startswith("boss"))), ("t.email REGEXP '^boss'", t3(lambda e: e.startswith("boss"))),
 ("t.email SIMILAR TO 'boss%'", lambda n, e, k, p: plain(e, "boss%")),
 ("t.num BETWEEN 5 AND 7", k3(lambda k: 5 <= k <= 7)), ("t.num NOT BETWEEN 5 AND 7", k3(lambda k: not 5 <= k <= 7)), ("t.num IN (5, 9)", k3(lambda k: k in (5, 9))), ("t.num NOT IN (5, 9)", k3(lambda k: k not in (5, 9))),
 ("t.num IS DISTINCT FROM 7", lambda n, e, k, p: k != 7), ("t.num IS NOT DISTINCT FROM 7", lambda n, e, k, p: k == 7), ("t.num IS NULL", lambda n, e, k, p: k is None), ("t.num IS NOT NULL", lambda n, e, k, p: k is not None), ("(t.num = 7) IS TRUE", lambda n, e, k, p: k == 7), ("(t.num = 7) IS NOT TRUE", lambda n, e, k, p: k != 7), ("t.num <> 7", k3(lambda k: k != 7)), ("NOT t.num = 7", k3(lambda k: k != 7))]
COUNT, TABLE = [0], {}
def run(q, params=None):  # the comment keeps the server from using the values of an earlier statement (B-353)
    COUNT[0] += 1; b = {"query": q if os.environ.get("NO_COMMENT") else f"{q} -- {COUNT[0]}"}
    if params is not None: b["params"] = params
    r = urllib.request.Request(U + "/query", json.dumps(b).encode(), {"content-type": "application/json"})
    try: return json.load(urllib.request.urlopen(r, timeout=60))
    except urllib.error.HTTPError as e: return "ERR " + e.read().decode(errors="replace")[:150]
def recs(d): return d if isinstance(d, str) else [x.get("values") or x for x in (d.get("result") or {}).get("records") or []]
def col(r, c): return next((v for k, v in r.items() if k.split(".")[-1] == c), None)
def lit(v): return "NULL" if v is None else str(v) if isinstance(v, int) else "'" + v.replace("'", "''") + "'"
def must(q):
    r = run(q)
    if isinstance(r, str): raise SystemExit(q + " -> " + r)
def ids(r, pick=lambda x: True): return r if isinstance(r, str) else sorted({col(x, "n") for x in r if pick(x)})
server = subprocess.Popen([EXE, "server", "--dev", "--http", "--http-bind", "127.0.0.1:15875", "--path", "", "--no-log-file", "--log-level", "error"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=__import__("tempfile").mkdtemp(prefix="b418-"))
bad = total = refused = 0
try:
    for _ in range(80):
        time.sleep(.25)
        try: urllib.request.urlopen(U + "/health", timeout=1); break
        except urllib.error.HTTPError: break
        except OSError: pass
    must("CREATE TABLE t (n INT PRIMARY KEY, email TEXT, num INT, pat TEXT)"); must("CREATE TABLE side (n INT PRIMARY KEY, tag TEXT)"); must("CREATE TABLE u (n INT PRIMARY KEY, email TEXT, num INT, pat TEXT, res TEXT)")
    must("CREATE TABLE d (n INT PRIMARY KEY, email TEXT, num INT, pat TEXT)"); must("CREATE TABLE t2 (n INT PRIMARY KEY, tag TEXT)")
    for r in ROWS:
        must("INSERT INTO t (n, email, num, pat) VALUES (%s)" % ", ".join(map(lit, r))); must(f"INSERT INTO side (n, tag) VALUES ({r[0]}, 'x')"); must("INSERT INTO u (n, email, num, pat, res) VALUES (%s, '-')" % ", ".join(map(lit, r)))
        must(f"INSERT INTO t2 (n, tag) VALUES ({r[0]}, 'x')")
    everyone = {r[0] for r in ROWS}; checks = 0
    forms = [(c, f, None) for c, f in C] + [(f"t.email {op} $1", dict(C)[f"t.email {op} 'boss%'"], ["boss%"]) for op in ("LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE")] + [(f"t.email {op} $1", lambda n, e, k, p: None, [None]) for op in ("LIKE", "NOT LIKE")]
    for cond, f, params in forms:
        if f is None: f = lambda n, e, k, p: None if k is None else str(k).startswith("7")
        yes = sorted(r[0] for r in ROWS if f(*r) is True); notfalse = sorted(r[0] for r in ROWS if f(*r) is not False); got = {}
        nulls = {r[0] for r in ROWS if f(*r) is None}
        inner = "(" + cond + ")" if " OR " in cond else cond  # OR binds weaker than the AND before it
        got["WHERE"] = (ids(recs(run(f"SELECT n FROM t WHERE {cond}", params))), yes)
        got["EXISTS"] = (ids(recs(run(f"SELECT n FROM side WHERE EXISTS (SELECT 1 FROM t WHERE t.n = side.n AND {inner})", params))), yes)
        got["NOT EXISTS"] = (ids(recs(run(f"SELECT n FROM side WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.n = side.n AND {inner})", params))), sorted(everyone - set(yes)))
        got["IN SELECT"] = (ids(recs(run(f"SELECT n FROM side WHERE n IN (SELECT n FROM t WHERE {cond})", params))), yes)
        got["CASE SELECT"] = (ids(recs(run(f"SELECT n, CASE WHEN {cond} THEN 'B' ELSE 'A' END AS x FROM t", params)), lambda x: col(x, "x") == "B"), yes)
        got["JOIN"] = (ids(recs(run(f"SELECT t.n FROM t JOIN t2 ON t2.n = t.n WHERE {cond}", params))), yes)
        got["CASE ORDER"] = (ids(recs(run(f"SELECT n FROM t ORDER BY CASE WHEN {cond} THEN 0 ELSE 1 END, n LIMIT {len(yes) or 1}", params))), yes or [1])
        got["DELETE"] = None; run("DELETE FROM d"); [run("INSERT INTO d (n, email, num, pat) VALUES (%s)" % ", ".join(map(lit, r))) for r in ROWS]
        r = run(f"DELETE FROM d WHERE {cond.replace('t.', '')}", params); got["DELETE"] = (r if isinstance(r, str) else ids(recs(run("SELECT n FROM d"))), sorted(everyone - set(yes)))
        got["HAVING"] = (ids(recs(run(f"SELECT n, email, num, pat FROM t GROUP BY n, email, num, pat HAVING {cond.replace('t.', '')}", params))), yes)
        c = cond.replace("t.", "")
        r = run(f"UPDATE u SET res = CASE WHEN {c} THEN 'B' ELSE 'A' END", params)
        got["CASE UPDATE"] = (r if isinstance(r, str) else ids(recs(run("SELECT n, res FROM u")), lambda x: x["res"] == "B"), yes)
        if params is None:
            checks += 1; r = run(f"CREATE TABLE c{checks} (n INT PRIMARY KEY, email TEXT, num INT, pat TEXT CHECK ({c}))")
            if isinstance(r, str): got["CHECK"] = (r, notfalse)
            else:
                for row in ROWS: run(f"INSERT INTO c{checks} (n, email, num, pat) VALUES (%s)" % ", ".join(map(lit, row)))
                got["CHECK"] = (ids(recs(run(f"SELECT n FROM c{checks}"))), notfalse)
        TABLE["(" + ", ".join(got) + ")"] = []; TABLE[f"{cond} {params or ''}"] = ["-" if isinstance(h, str) else "." if h == w else "n" if nulls and set(h) ^ set(w) == nulls else "x" for h, w in got.values()]
        for place, (have, want) in got.items():
            total += 1; error = isinstance(have, str); refused += error; wrong = have != want; bad += wrong and not error
            if (wrong and not error) or ALL and error: print(f"{'ERROR' if error else 'WRONG':6}{cond:34}{place:12} got {have if error else have} want {want}")
    print(); print("places per condition: . right, x wrong, - refused, n only the rows with NULL differ (B-383)"); [print(f"{c:44}{''.join(m)}") for c, m in TABLE.items()]
finally: server.kill(); server.wait()
print(f"{total} checks, {bad} wrong, {refused} refused with an error")
