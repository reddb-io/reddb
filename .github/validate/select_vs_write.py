# usage: python select_vs_write.py <red executable> [output folder]
# B-428: UPDATE and DELETE must change exactly the rows that SELECT lists, with NULL in the data.
# Every condition also has the answer of standard SQL, computed here with None for "unknown".
import collections, json, os, shutil, sys, tempfile
exe, out = os.path.abspath(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else os.path.join(tempfile.gettempdir(), 'b428')
sys.argv = ['compare_types.py', exe, out]
os.environ['B402_PORT'] = '18648'
import compare_types as C
folder = tempfile.mkdtemp(prefix='b428-')
s = C.Server(folder); s.start()
# id, enabled, n, m, name, day, price. The row 9 has only an id.
ROWS = [(1, True, 5, 5, 'anna', '2025-05-31', '9.50'), (2, False, 50, 5, 'bob', '2025-06-01', '10.00'), (3, None, None, 5, None, None, None), (4, True, None, None, 'Alan', '2025-10-01', None),
        (5, None, 7, None, 'carl', None, '100.00'), (6, False, 5, 7, None, '1999-12-31', '7.00'), (7, True, 0, 0, '', '2025-06-02', '0.00'), (8, None, -3, 3, 'ab', '2025-06-01', None), (9, None, None, None, None, None, None)]
KEYS = ('id', 'enabled', 'n', 'm', 'name', 'day', 'price')
lift = lambda f: lambda *a: None if None in a else f(*a)
neg = lambda x: None if x is None else not x
both = lambda a, b: False if a is False or b is False else None if a is None or b is None else True
either = lambda a, b: True if a is True or b is True else None if a is None or b is None else False
def isin(x, vals):
    if x is None: return None
    return True if x in [v for v in vals if v is not None] else None if None in vals else False
eq, lt, gt, ge = lift(lambda a, b: a == b), lift(lambda a, b: a < b), lift(lambda a, b: a > b), lift(lambda a, b: a >= b)
between = lift(lambda x, a, b: a <= x <= b)
like = lift(lambda x, p: x.startswith(p))
ilike = lift(lambda x, p: x.lower().startswith(p.lower()))
P = lambda r: None if r['price'] is None else float(r['price'])
BASE = [  # (SQL, the answer of standard SQL for one row)
    ('enabled', lambda r: r['enabled']), ('enabled = true', lambda r: r['enabled']), ('enabled = false', lambda r: neg(r['enabled'])), ('enabled <> true', lambda r: neg(r['enabled'])),
    ('enabled IS NULL', lambda r: r['enabled'] is None), ('enabled IS NOT NULL', lambda r: r['enabled'] is not None),
    ('n = 5', lambda r: eq(r['n'], 5)), ('n <> 5', lambda r: neg(eq(r['n'], 5))), ('n > 5', lambda r: gt(r['n'], 5)), ('n <= 5', lambda r: neg(gt(r['n'], 5))), ('n BETWEEN 1 AND 10', lambda r: between(r['n'], 1, 10)),
    ('n IN (5, 7)', lambda r: isin(r['n'], [5, 7])), ('n IN (5, NULL)', lambda r: isin(r['n'], [5, None])), ('n IS NULL', lambda r: r['n'] is None), ('n = m', lambda r: eq(r['n'], r['m'])), ('n <> m', lambda r: neg(eq(r['n'], r['m']))), ('n < m', lambda r: lt(r['n'], r['m'])),
    ('n + 1 > 6', lambda r: gt(r['n'], 5)), ('COALESCE(n, 0) = 0', lambda r: (r['n'] or 0) == 0), ('ABS(n) = 5', lambda r: eq(r['n'], 5)),
    ("name = 'bob'", lambda r: eq(r['name'], 'bob')), ("name <> 'bob'", lambda r: neg(eq(r['name'], 'bob'))), ("name LIKE 'a%'", lambda r: like(r['name'], 'a')), ("name ILIKE 'a%'", lambda r: ilike(r['name'], 'a')), ("name = ''", lambda r: eq(r['name'], '')),
    ("LOWER(name) = 'alan'", lambda r: eq(None if r['name'] is None else r['name'].lower(), 'alan')), ("name IN ('anna', 'bob')", lambda r: isin(r['name'], ['anna', 'bob'])), ("name STARTS WITH 'a'", lambda r: like(r['name'], 'a')),
    ("day < '2025-06-01'", lambda r: lt(r['day'], '2025-06-01')), ("day = '2025-06-01'", lambda r: eq(r['day'], '2025-06-01')), ("day IN ('2025-06-01', '2025-10-01')", lambda r: isin(r['day'], ['2025-06-01', '2025-10-01'])),
    ('price < 10', lambda r: lt(P(r), 10)), ('price = 10', lambda r: eq(P(r), 10)), ('price IN (7, 100)', lambda r: isin(P(r), [7, 100])),
    ('n IN (SELECT x FROM five)', lambda r: isin(r['n'], [5, 50])), ('n IN (SELECT x FROM withnull)', lambda r: isin(r['n'], [5, None])), ('EXISTS (SELECT 1 FROM five WHERE five.x = {t}.n)', lambda r: r['n'] in (5, 50)),
    ('n > 0 AND enabled', lambda r: both(gt(r['n'], 0), r['enabled'])), ('n > 0 OR enabled', lambda r: either(gt(r['n'], 0), r['enabled'])), ("enabled AND name <> 'bob'", lambda r: both(r['enabled'], neg(eq(r['name'], 'bob')))),
    ("CASE WHEN n > 5 THEN 'high' ELSE 'low' END = 'low'", lambda r: gt(r['n'], 5) is not True)]
wrap = lambda sql: sql if sql == 'enabled' else '(%s)' % sql
CONDS = BASE + [('NOT ' + wrap(q), (lambda f: lambda r: neg(f(r)))(f)) for q, f in BASE]
CONDS += [("name NOT LIKE 'a%'", lambda r: neg(like(r['name'], 'a'))), ("name NOT ILIKE 'a%'", lambda r: neg(ilike(r['name'], 'a'))), ('n NOT IN (5, 7)', lambda r: neg(isin(r['n'], [5, 7]))), ('n NOT IN (5, NULL)', lambda r: neg(isin(r['n'], [5, None]))),
          ('n NOT BETWEEN 1 AND 10', lambda r: neg(between(r['n'], 1, 10))), ('n NOT IN (SELECT x FROM five)', lambda r: neg(isin(r['n'], [5, 50]))), ('n NOT IN (SELECT x FROM withnull)', lambda r: neg(isin(r['n'], [5, None]))),
          ('NOT EXISTS (SELECT 1 FROM five WHERE five.x = {t}.n)', lambda r: r['n'] not in (5, 50)), ('NOT (NOT enabled)', lambda r: r['enabled']), ('id > 0 AND NOT enabled', lambda r: neg(r['enabled'])), ('NOT enabled AND NOT (n > 5)', lambda r: both(neg(r['enabled']), neg(gt(r['n'], 5)))),
          ('NOT enabled OR n = 5', lambda r: either(neg(r['enabled']), eq(r['n'], 5))), ('enabled IS NOT TRUE', lambda r: r['enabled'] is not True), ('n IS DISTINCT FROM 5', lambda r: r['n'] != 5), ('n IS NOT DISTINCT FROM 5', lambda r: r['n'] == 5)]
PARAMS = [('n = $1', [5], CONDS[6][1]), ('NOT (n = $1)', [5], lambda r: neg(eq(r['n'], 5))), ('n <> $1', [5], lambda r: neg(eq(r['n'], 5))), ('n NOT IN ($1, $2)', [5, 7], lambda r: neg(isin(r['n'], [5, 7]))), ('NOT (name ILIKE $1)', ['a%'], lambda r: neg(ilike(r['name'], 'a'))),
          ('name NOT LIKE $1', ['a%'], lambda r: neg(like(r['name'], 'a'))), ('enabled = $1', [False], lambda r: neg(r['enabled'])), ('NOT (enabled = $1)', [True], lambda r: neg(r['enabled'])), ('NOT (day < $1)', ['2025-06-01'], lambda r: neg(lt(r['day'], '2025-06-01')))]
lit = lambda v: 'NULL' if v is None else str(v).lower() if isinstance(v, bool) else str(v) if isinstance(v, int) else "'%s'" % v
def insert(t, ids): s.must('INSERT INTO %s (id, enabled, n, m, name, day, price, mark) VALUES %s' % (t, ', '.join('(%s, 0)' % ', '.join(map(lit, r)) for r in ROWS if r[0] in ids)))
every, results = {r[0] for r in ROWS}, []
def check(t, setup, when):
    for sql, params, f in [(q, None, f) for q, f in CONDS] + PARAMS:
        want = {r[0] for r in ROWS if f(dict(zip(KEYS, r))) is True}
        where = sql.replace('{t}', t)
        r, e1 = s.q('SELECT id FROM %s WHERE %s' % (t, where), params); sel = None if e1 else C.ids(r)
        _, e2 = s.q('UPDATE %s SET mark = 1 WHERE %s' % (t, where), params)
        upd = C.ids(s.must('SELECT id FROM %s WHERE mark = 1' % t)); s.must('UPDATE %s SET mark = 0 WHERE id > 0' % t)
        _, e3 = s.q('DELETE FROM %s WHERE %s' % (t, where), params)
        gone = every - C.ids(s.must('SELECT id FROM %s WHERE id > 0' % t))
        if gone: insert(t, gone)
        results.append(dict(sql=sql, setup=setup, when=when, params=params, want=sorted(want), select=None if e1 else sorted(sel), update=None if e2 and not upd else sorted(upd), delete=None if e3 and not gone else sorted(gone), error=e1 or e2 or e3))
try:
    s.must('CREATE TABLE five (x INT)'); s.must('INSERT INTO five (x) VALUES (5), (50)')
    s.must('CREATE TABLE withnull (x INT)'); s.must('INSERT INTO withnull (x) VALUES (5), (NULL)')
    for setup in ('none', 'BTREE', 'HASH'):
        t = 'w_' + setup.lower()
        s.must('CREATE TABLE %s (id INT, enabled BOOLEAN, n INT, m INT, name TEXT, day DATE, price DECIMAL, mark INT)' % t)
        insert(t, every)
        if setup != 'none':
            for c in KEYS[1:]: s.must('CREATE INDEX x_%s_%s ON %s (%s) USING %s' % (t, c, t, c, setup))
        check(t, setup, 'memory')
    s.restart_from_disk()
    for setup in ('none', 'BTREE', 'HASH'): check('w_' + setup.lower(), setup, 'after a restart')
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
os.makedirs(out, exist_ok=True)
json.dump(results, open(os.path.join(out, 'select_vs_write.json'), 'w'))
groups, too_many, differ, sqlbad, refused = collections.OrderedDict(), 0, 0, 0, 0
for r in results:
    kinds = []
    for st in ('update', 'delete'):
        if r['select'] is not None and r[st] is not None and r[st] != r['select']:
            kinds.append('%s changes %s' % (st.upper(), 'MORE than SELECT shows' if set(r[st]) - set(r['select']) else 'fewer than SELECT shows'))
        if r['select'] is None and r[st]: kinds.append('%s changes rows, SELECT is an error' % st.upper())
    if kinds: differ += 1; too_many += any('MORE' in k or 'error' in k for k in kinds)
    if r['select'] is not None and r['select'] != r['want']: kinds.append('SELECT is not standard SQL'); sqlbad += 1
    if None in (r['select'], r['update'], r['delete']): refused += 1; kinds.append('an error in ' + ', '.join(k for k in ('select', 'update', 'delete') if r[k] is None))
    if kinds: groups.setdefault((r['sql'], '; '.join(kinds)), []).append(r)
for (q, k), rs in groups.items():
    r = rs[0]
    print('%-5s %-52s %-14s standard %s | SELECT %s | UPDATE %s | DELETE %s | %s%s' % ('WRONG' if 'changes' in k else 'note', q, ','.join(sorted({x['setup'] for x in rs})), r['want'], r['select'], r['update'], r['delete'], k, ' ' + r['error'][-70:].replace('\n', ' ') if r['error'] else ''))
print('RESULT: %s, %d conditions, UPDATE or DELETE differ from SELECT in %d, with more rows in %d; SELECT differs from standard SQL in %d (B-382, B-383), %d with an error' % ('FAIL' if differ else 'PASS', len(results), differ, too_many, sqlbad, refused))
sys.exit(1 if differ else 0)
