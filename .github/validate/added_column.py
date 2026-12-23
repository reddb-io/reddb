# usage: python added_column.py <red executable> [result.jsonl]
# B-476: tables with a column from ALTER TABLE ... ADD COLUMN, without a restart. Reads and writes with a subquery
# that filters, sorts or groups by the new column. No statement has a comment: on the INSERT it hides B-476.
# 'control' is the same table with the column there from the start: what is wrong there too isn't B-476.
# ADDED_LAYOUTS=control,index runs only these.
# The right rows come from SQLite. A write to the table with the new column always gets a fresh table.
import collections, json, os, shutil, sqlite3, sys, tempfile
exe, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else None
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = os.environ.get('ADDED_PORT', '18694')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_types as C

VALUES = {'INT': [40, 10, 30, 20, 25, 45, 5, 25], 'TEXT': ['h', 'b', 'f', 'd', 'e', 'k', 'a', 'e'], 'FLOAT': [4.5, 1.5, 3.5, 2.5, 2.75, 5.5, .5, 2.75]}
MID, HIGH = {'INT': '22', 'TEXT': "'d5'", 'FLOAT': '2.6'}, {'INT': '35', 'TEXT': "'g'", 'FLOAT': '4.0'}
LAYOUTS = ['control', 'empty table', 'rows first', 'old rows filled', 'index', 'second column', 'one INSERT', 'parameters']
SUBS = [  # name, condition on the target t; {r} is the table with the new column x
    ('filter =', 'id IN (SELECT id FROM {r} WHERE x = {eq})'),
    ('filter >', 'id IN (SELECT id FROM {r} WHERE x > {m})'),
    ('filter <', 'id IN (SELECT id FROM {r} WHERE x < {m})'),
    ('filter BETWEEN', 'id IN (SELECT id FROM {r} WHERE x BETWEEN {m} AND {h})'),
    ('filter IS NULL', 'id IN (SELECT id FROM {r} WHERE x IS NULL)'),
    ('filter IS NOT NULL', 'id IN (SELECT id FROM {r} WHERE x IS NOT NULL)'),
    ('filter id and x', 'id IN (SELECT id FROM {r} WHERE id > 2 AND x > {m})'),
    ('filter, NOT IN', 'id NOT IN (SELECT id FROM {r} WHERE x > {m})'),
    ('sort, 1', 'id IN (SELECT id FROM {r} WHERE x IS NOT NULL ORDER BY x LIMIT 1)'),
    ('sort DESC, 1', 'id IN (SELECT id FROM {r} WHERE x IS NOT NULL ORDER BY x DESC LIMIT 1)'),
    ('sort with a range', 'id IN (SELECT id FROM {r} WHERE id > 4 ORDER BY x LIMIT 1)'),
    ('sort DESC with a range', 'id IN (SELECT id FROM {r} WHERE id > 4 AND id < 8 ORDER BY x DESC LIMIT 1)'),
    ('sort, = ', 'id = (SELECT id FROM {r} WHERE id >= 5 ORDER BY x DESC LIMIT 1)'),
    ('group', 'id IN (SELECT MIN(id) FROM {r} WHERE id > 4 GROUP BY x)'),
    ('group, all rows', 'id IN (SELECT MIN(id) FROM {r} WHERE x IS NOT NULL GROUP BY x)'),
    ('group HAVING COUNT', 'id IN (SELECT MAX(id) FROM {r} WHERE id > 4 GROUP BY x HAVING COUNT(*) > 1)'),
    ('group HAVING x', 'id IN (SELECT MIN(id) FROM {r} WHERE id > 4 GROUP BY x HAVING x > {m})'),
    ('value IN', 'v IN (SELECT x FROM {r} WHERE id > 4)'),
    ('value NOT IN', 'v NOT IN (SELECT x FROM {r} WHERE id > 4 AND x IS NOT NULL)'),
    ('value DISTINCT', 'v IN (SELECT DISTINCT x FROM {r} WHERE id > 5)'),
    ('value MAX', 'v = (SELECT MAX(x) FROM {r} WHERE id > 4)'),
    ('value MIN', 'v <= (SELECT MIN(x) FROM {r} WHERE id > 4)'),
    ('EXISTS', 'EXISTS (SELECT 1 FROM {r} WHERE {r}.id = {t}.id AND {r}.x > {m})'),
    ('NOT EXISTS', 'NOT EXISTS (SELECT 1 FROM {r} WHERE {r}.id = {t}.id AND {r}.x > {m})'),
    ('EXISTS on x', 'EXISTS (SELECT 1 FROM {r} WHERE {r}.x = {t}.v AND {r}.id > 4)'),
    ('view of rows', 'id IN (SELECT id FROM (SELECT id, x FROM {r} WHERE id > 4) q WHERE q.x > {m})'),
]
OWN = [  # the target itself has the new column
    ('own >', 'x > {m}', ''), ('own <', 'x < {m}', ''), ('own id and x', 'id > 2 AND x > {m}', ''), ('own IS NULL', 'x IS NULL', ''), ('own NOT', 'NOT (x > {m}) AND x IS NOT NULL', ''),
    ('own sort', 'id > 4', ' ORDER BY x LIMIT 1'), ('own sort DESC', 'id > 4', ' ORDER BY x DESC LIMIT 1'), ('own sort, x IS NOT NULL', 'x IS NOT NULL', ' ORDER BY x DESC LIMIT 1'),
    ('own subquery sort', 'id IN (SELECT id FROM {r} WHERE id > 4 ORDER BY x LIMIT 1)', ''), ('own subquery filter', 'id IN (SELECT id FROM {r} WHERE x > {m})', ''),
    ('own subquery MAX', 'x = (SELECT MAX(x) FROM {r} WHERE id > 4)', ''), ('own group', 'id IN (SELECT MIN(id) FROM {r} WHERE id > 4 GROUP BY x)', ''),
]
lit = lambda v: 'NULL' if v is None else "'%s'" % v if isinstance(v, str) else str(v)
folder = tempfile.mkdtemp(prefix='added-')
s = C.Server(folder); s.start()
lite = sqlite3.connect(':memory:')
n = checks = 0; mark = 100
bad = collections.OrderedDict(); count = collections.Counter(); out = open(OUT, 'w', encoding='utf-8') if OUT else None


def both(sql):
    e = s.q(sql)[1]
    if e:
        raise SystemExit('%s -> %s' % (sql, e))
    lite.execute(sql.replace(' USING HASH', ''))


def make(layout, kind, own):
    """The table with the new column x, and the target t (the same one when `own`)."""
    global n
    n += 1
    r, vals = 'r%d' % n, VALUES[kind]
    both('CREATE TABLE %s (id INT, a INT%s%s)' % (r, ', mark INT' if own else '', ', x ' + kind if layout == 'control' else ''))
    old = 0 if layout == 'empty table' else 4
    one = lambda i, x: both('INSERT INTO %s (id, a%s) VALUES (%d, %d%s)' % (r, ', x' if x else '', i, i, ', ' + lit(vals[i - 1]) if x else ''))
    for i in range(1, old + 1):
        one(i, False)
    if layout == 'second column':
        both('ALTER TABLE %s ADD COLUMN w INT' % r)
    if layout != 'control':
        both('ALTER TABLE %s ADD COLUMN x %s' % (r, kind))
    if layout == 'old rows filled':
        for i in range(1, 5):
            both('UPDATE %s SET x = %s WHERE id = %d' % (r, lit(vals[i - 1]), i))
    if layout == 'one INSERT':
        both('INSERT INTO %s (id, a, x) VALUES %s' % (r, ', '.join('(%d, %d, %s)' % (i, i, lit(vals[i - 1])) for i in range(5, 9))))
    elif layout == 'parameters':
        for i in range(5, 9):
            e = s.q('INSERT INTO %s (id, a, x) VALUES ($1, $2, $3)' % r, [i, i, vals[i - 1]])[1]
            if e: raise SystemExit(e)
            lite.execute('INSERT INTO %s (id, a, x) VALUES (?, ?, ?)' % r, (i, i, vals[i - 1]))
    else:
        for i in range(old + 1, 9):
            one(i, True)
    if layout == 'index':
        both('CREATE INDEX ix%d ON %s (x)' % (n, r))
    if own:
        both('CREATE UNIQUE INDEX uq%d ON %s (id) USING HASH' % (n, r))
        return r, r
    t = 't%d' % n
    both('CREATE TABLE %s (id INT, v %s, mark INT)' % (t, kind))
    both('CREATE UNIQUE INDEX uq%d ON %s (id) USING HASH' % (n, t))
    for i in range(1, 9):
        both('INSERT INTO %s (id, v, mark) VALUES (%d, %s, 0)' % (t, i, lit(vals[(i + 2) % 8])))
    return r, t


def ids(sql):
    rows, e = s.q(sql)
    return (None, e) if e else (sorted(int(x['id']) for x in rows), None)


def check(layout, kind, name, op, sql, got, want, e):
    global checks
    checks += 1
    state = 'refused' if e and not got else 'right' if got == want and not e else 'WRONG'
    count[op, state, 'control' if layout == 'control' else 'added'] += 1
    if out:
        out.write(json.dumps(dict(layout=layout, type=kind, name=name, op=op, sql=sql, got=got, want=want, error=e, state=state)) + '\n')
    if state != 'right':
        bad.setdefault((state, op, name, 'control' if layout == 'control' else 'added'), []).append('%s, %s: %s  got %s right %s%s' % (layout, kind, sql, got, want, '  ' + e[:120] if e else ''))


try:
    for kind in VALUES:
        for layout in LAYOUTS if kind == 'INT' else LAYOUTS[:3]:
            if os.environ.get('ADDED_LAYOUTS') and layout not in os.environ['ADDED_LAYOUTS'].split(','):
                continue
            shared = make(layout, kind, False)
            for own, cases in ((False, [c + ('',) for c in SUBS]), (True, OWN)):
                for name, cond, tail in cases:
                    for op in ('SELECT', 'DELETE', 'UPDATE', 'UPSERT', 'INSERT SELECT'):
                        if op == 'UPSERT' and tail:
                            continue
                        r, t = make(layout, kind, own) if own else shared
                        mark += 1
                        c = cond.format(r=r, t=t, m=MID[kind], h=HIGH[kind], eq=lit(VALUES[kind][4]))
                        want = sorted(i for i, in lite.execute('SELECT id FROM %s WHERE %s%s' % (t, c, tail)))
                        if op == 'SELECT':
                            sql = 'SELECT id FROM %s WHERE %s%s' % (t, c, tail)
                            got, e = ids(sql)
                        elif op == 'DELETE':
                            sql = 'DELETE FROM %s WHERE %s%s' % (t, c, tail)
                            e = s.q(sql)[1]
                            left = ids('SELECT id FROM %s' % t)[0]
                            got = [i for i in range(1, 9) if i not in left]
                            for i in [] if own else got:  # back for the next case
                                e2 = s.q('INSERT INTO %s (id, v, mark) VALUES (%d, %s, 0)' % (t, i, lit(VALUES[kind][(i + 2) % 8])))[1]
                                if e2: raise SystemExit(e2)
                        elif op == 'UPDATE':
                            sql = 'UPDATE %s SET mark = %d WHERE %s%s' % (t, mark, c, tail)
                            e = s.q(sql)[1]
                            got = ids('SELECT id FROM %s WHERE mark = %d' % (t, mark))[0]
                        elif op == 'UPSERT':
                            e = None
                            up = c.replace('id IN (SELECT', t + '.id IN (SELECT').replace('id NOT IN (SELECT', t + '.id NOT IN (SELECT').replace('id = (SELECT', t + '.id = (SELECT')
                            for a in ('v IN', 'v NOT IN', 'v = ', 'v <= '):
                                up = t + '.' + up if up.startswith(a) else up
                            if own and not up.startswith(t):
                                up = up.replace('x ', t + '.x ').replace('id > 2', t + '.id > 2')
                            for i in range(1, 9):
                                sql = 'INSERT INTO %s (id, mark) VALUES (%d, 0) ON CONFLICT (id) DO UPDATE SET mark = %d WHERE %s' % (t, i, mark, up)
                                e = s.q(sql)[1] or e
                            got = ids('SELECT id FROM %s WHERE mark = %d' % (t, mark))[0]
                        else:
                            both('CREATE TABLE d%d (id INT)' % mark)
                            sql = 'INSERT INTO d%d (id) SELECT id FROM %s WHERE %s%s' % (mark, t, c, tail)
                            e = s.q(sql)[1]
                            got = ids('SELECT id FROM d%d' % mark)[0]
                        check(layout, kind, name, op, sql, got, want, e)
            # the stored value of the new column in a copy
            for tail in ('WHERE id > 4', 'WHERE id > 4 ORDER BY x', '', 'WHERE x IS NOT NULL'):
                r, _ = make(layout, kind, True)
                both('CREATE TABLE c%d (id INT, x %s)' % (n, kind))
                sql = 'INSERT INTO c%d (id, x) SELECT id, x FROM %s %s' % (n, r, tail)
                e = s.q(sql)[1]
                rows = s.q('SELECT id, x FROM c%d' % n)[0]
                got = sorted([int(x['id']), x.get('x')] for x in rows)
                check(layout, kind, 'stored value ' + tail, 'COPY', sql, got, sorted(map(list, lite.execute('SELECT id, x FROM %s %s' % (r, tail)))), e)
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
for (state, op, name, where), v in bad.items():
    note = '' if where == 'control' else '  (the control too)' if (state, op, name, 'control') in bad else '  ONLY WITH THE ADDED COLUMN'
    print('%s  %s  %s  %s%s  %d times, e.g. %s' % (state, where, op, name, note, len(v), v[0][:330]))
print(dict(sorted(('%s %s %s' % k, v) for k, v in count.items())))
only = sum(len(v) for k, v in bad.items() if k[3] == 'added' and k[0] == 'WRONG' and k[:3] + ('control',) not in bad)
wrong, refused = sum(v for k, v in count.items() if k[1] == 'WRONG'), sum(v for k, v in count.items() if k[1] == 'refused')
print('RESULT: %s, %d checks, %d wrong, %d of them only with the added column, %d refused' % ('FAIL' if only else 'PASS', checks, wrong, only, refused))
