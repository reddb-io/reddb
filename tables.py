# tables.py PROGRAM DIR good|bad: B-651 with 330 tables whose names have 40 letters, with and without `--role primary`. Loopback, made-up data.
# good: every check must pass. bad: only prints (the published v1.62.24).
import json, os, sys, time
RED, ROOT, WANT = sys.argv[1:4]; sys.argv = ["versions.py", RED, RED, ROOT]
source = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "versions.py")).read().split('\nfor end in ("kill"')[0]
exec(source)
def table(n): return f"table_{n}_" + "x" * (33 - len(str(n)))
def health(where):
    s, t = call("/health"); check(f"{where}: health", s == 200, "" if s == 200 else str(s) + " " + t[t.find('"issues"'):][:160])
def answers(where, n, stored):
    """Every answer to an INSERT must agree with what is stored."""
    for i in range(n, n + 30):
        s, t = sql(f"INSERT INTO {table(i)} (id) VALUES ({1000 + i})"); stored[i] = (s, t[:120])
def agree(where, stored):
    lost = []; hidden = []
    for i, (s, t) in stored.items():
        got = rows(f"SELECT id FROM {table(i)} WHERE id = {1000 + i}"); there = isinstance(got, list) and len(got) == 1
        if s == 200 and not there: lost.append((i, got))
        if s != 200 and there: hidden.append((i, t))
    check(f"{where}: confirmed and missing", not lost, f"{len(lost)} of {len(stored)} {lost[:1]}"); check(f"{where}: reported as failed and stored", not hidden, f"{len(hidden)} of {len(stored)} {hidden[:1]}")
for role in ("primary", "standalone"):
    print(f"\n=== 330 tables, --role {role}", flush=True); FLAGS[:] = ["--role", role]; d = f"{ROOT}/tables-{role}"; os.makedirs(d); p = start(RED, d); first = None; refused = []
    for n in range(330):
        s, t = sql(f"CREATE TABLE {table(n)} (id INT)")
        if s != 200: refused.append((n, s, t[:120]))
        if first is None and n % 5 == 4 and call("/health")[0] != 200: first = n + 1
    print("   first health that is not 200, at table:", first); check("330 tables", not refused, f"refused {len(refused)} {refused[:1]}"); stored = {}
    s, t = call("/checkpoint", {}); check("checkpoint", s == 200, t[:160] if s != 200 else ""); health("before the restart"); answers("before the restart", 0, stored); agree("before the restart", stored)
    for end in ("stop", "kill"):
        stop(p, end == "kill"); p = start(RED, d); check(f"starts after a {end}", bool(p))
        if not p: break
        health(f"after a {end}"); agree(f"after a {end}", stored); answers(f"after a {end}", 100 if end == "stop" else 200, stored); agree(f"after a {end}, new rows", stored)
        s, t = call("/checkpoint", {}); check(f"after a {end}: checkpoint", s == 200, t[:160] if s != 200 else "")
    if p: stop(p)
print("\nFAIL", bad); sys.exit(bool(bad) and WANT == "good")
