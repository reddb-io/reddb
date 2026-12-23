# usage: python nested_subquery.py <red executable> [part of a condition]
# Which rows does a condition with a nested subquery choose in SELECT, UPDATE, DELETE and INSERT SELECT?
# The right rows come from SQLite. An error that changes nothing is only counted. No NULL in t.
import collections, json, os, shutil, sqlite3, sys, tempfile
exe, ONLY = os.path.abspath(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else ''
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = os.environ.get('NESTED_PORT', '18654')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_types as C

T = [(i, i % 4) for i in range(1, 9)]
A = [(11, 1, 5), (12, 2, 1), (13, 3, 7), (14, 4, 2), (15, 5, 9), (16, 2, 6)]
B = [(21, 11, 1), (22, 13, 3), (23, 14, 2), (24, 16, 5), (25, 99, 1)]
TABLES = {'t': 'id INT, n INT, mark INT', 'a': 'id INT, t_id INT, v INT', 'b': 'id INT, a_id INT, w INT', 'copies': 'id INT'}
VIEWS = {
    'v_a': 'SELECT id, t_id, v FROM a WHERE v > 1',
    'v_b': 'SELECT id, a_id, w FROM b WHERE w > 1',
    'v_ids': 'SELECT a_id FROM b WHERE EXISTS (SELECT 1 FROM t WHERE t.id = b.w)',
    'v_ids_not': 'SELECT a_id FROM b WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.id = b.w AND t.n > 1)',
    'v_in': 'SELECT id, t_id, v FROM a WHERE id IN (SELECT a_id FROM b WHERE w > 1)',
    'v_notin': 'SELECT id, t_id, v FROM a WHERE id NOT IN (SELECT a_id FROM b WHERE w > 1)',
    'v_exists': 'SELECT id, t_id, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)',
    'v_notexists': 'SELECT id, t_id, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)',
}
# (name, WITH in front, FROM). The columns of x are id, t_id and v.
SOURCES = [('table', '', 'a x'), ('join', '', 'a x JOIN b y ON y.a_id = x.id'), ('left join', '', 'a x LEFT JOIN b y ON y.a_id = x.id'),
           ('view join', '', 'v_a x JOIN b y ON y.a_id = x.id'), ('cte', 'WITH chosen AS (SELECT id, t_id, v FROM a WHERE v > 1) ', 'chosen x'),
           ('cte exists', 'WITH chosen AS (SELECT id, t_id, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)) ', 'chosen x'),
           ('derived', '', '(SELECT id, t_id, v FROM a WHERE v > 1) AS x'),
           ('join view', '', 'a x JOIN v_b y ON y.a_id = x.id'), ('two joins', '', 'a x JOIN b y ON y.a_id = x.id JOIN t tt ON tt.id = x.t_id')] + [(v, '', v + ' x') for v in VIEWS if v not in ('v_b', 'v_ids', 'v_ids_not')]
NESTED = [('no', 'x.v > 2'), ('in', 'x.id IN (SELECT a_id FROM b WHERE w > 1)'), ('not in', 'x.id NOT IN (SELECT a_id FROM b WHERE w > 1)'),
          ('exists', 'EXISTS (SELECT 1 FROM b z WHERE z.a_id = x.id)'), ('not exists', 'NOT EXISTS (SELECT 1 FROM b z WHERE z.a_id = x.id)'),
          ('not in, exists', 'x.id NOT IN (SELECT z.a_id FROM b z WHERE EXISTS (SELECT 1 FROM t tt WHERE tt.id = z.w))'),
          ('not in, not exists', 'x.id NOT IN (SELECT z.a_id FROM b z WHERE NOT EXISTS (SELECT 1 FROM t tt WHERE tt.id = z.w AND tt.n > 1))'),
          ('not in, view exists', 'x.id NOT IN (SELECT a_id FROM v_ids)'), ('in, view exists', 'x.id IN (SELECT a_id FROM v_ids)'), ('not in, view not exists', 'x.id NOT IN (SELECT a_id FROM v_ids_not)'),
          ('in, exists', 'x.id IN (SELECT z.a_id FROM b z WHERE EXISTS (SELECT 1 FROM t tt WHERE tt.id = z.w AND tt.n > 1))'), ('in, not in', 'x.id IN (SELECT a_id FROM b WHERE w NOT IN (SELECT id FROM t WHERE n > 1))'),
          ('not in, not in', 'x.id NOT IN (SELECT a_id FROM b WHERE w NOT IN (SELECT id FROM t WHERE n > 1))'),
          ('scalar', 'x.v > (SELECT MAX(w) FROM b)'), ('or', '(x.v = 9 OR x.id NOT IN (SELECT a_id FROM b WHERE w > 1))')]
OUTER = [('id IN', 'id IN ({s})'), ('id NOT IN', 'id NOT IN ({s})'), ('n AND id IN', 'n > 0 AND id IN ({s})'),
         ('IN', 't.id IN ({s})'), ('NOT IN', 't.id NOT IN ({s})'), ('NOT (IN)', 'NOT (t.id IN ({s}))'), ('EXISTS', 'EXISTS ({c})'), ('NOT EXISTS', 'NOT EXISTS ({c})'),
         ('AND', 't.n > 0 AND t.id NOT IN ({s})'), ('OR', 't.n = 0 OR t.id IN ({s})'), ('=', 't.id = (SELECT MAX(tt.id) FROM t tt WHERE tt.id IN ({s}))')]

# These must run: with everything refused, a PASS would say nothing.
PLAIN, MUST_RUN = ('table', 'join', 'left join', 'two joins'), ('no', 'in', 'not in', 'in, not in', 'not in, not in', 'scalar', 'or')

lite = sqlite3.connect(':memory:')
lite.execute('PRAGMA case_sensitive_like = 1')
folder = tempfile.mkdtemp(prefix='nested-')
s = C.Server(folder)
s.start()
count = 0
OUT = open(os.environ['NESTED_OUT'], 'w', encoding='utf-8') if os.environ.get('NESTED_OUT') else None  # every statement with its answer


def run(sql):
    global count
    count += 1  # no statement repeats an earlier text (B-353)
    return s.q('%s -- %d' % (sql, count))


def must(sql):
    rows, e = run(sql)
    if e:
        raise SystemExit('%s -> %s' % (sql, e))
    return rows


def ids(rows):
    return {int(next(iter(r.values()))) for r in rows or []}


def fill():
    must('INSERT INTO t (id, n, mark) VALUES %s' % ', '.join('(%d, %d, 0)' % r for r in T))


ALL = {i for i, _ in T}
seen, refused, total, broken, ran = collections.Counter(), collections.Counter(), 0, 0, collections.defaultdict(collections.Counter)
try:
    for name, columns in TABLES.items():
        s.must('CREATE TABLE %s (%s)' % (name, columns))
        lite.execute('CREATE TABLE %s (%s)' % (name, columns))
    fill()
    for name, rows in (('a', A), ('b', B)):
        s.must('INSERT INTO %s VALUES %s' % ('%s (%s)' % (name, ', '.join(c.split()[0] for c in TABLES[name].split(', '))), ', '.join(map(str, rows))))
        lite.executemany('INSERT INTO %s VALUES (?, ?, ?)' % name, rows)
    lite.executemany('INSERT INTO t VALUES (?, ?, 0)', T)
    for name, sql in VIEWS.items():
        s.must('CREATE VIEW %s AS %s' % (name, sql))
        lite.execute('CREATE VIEW %s AS %s' % (name, sql))
    for source, before, table in SOURCES:
        for nested, inner in NESTED:
            for outer, shape in OUTER:
                plain = 'SELECT x.t_id FROM %s WHERE %s' % (table, inner)
                correlated = 'SELECT 1 FROM %s WHERE x.t_id = t.id AND %s' % (table, inner)
                cond = shape.format(s=plain, c=correlated)
                if ONLY not in cond:
                    continue
                want = {r[0] for r in lite.execute(before + 'SELECT t.id FROM t WHERE ' + cond)}
                for what in ('SELECT', 'UPDATE', 'DELETE', 'INSERT SELECT'):
                    total += 1
                    if what == 'SELECT':
                        rows, e = run(before + 'SELECT t.id FROM t WHERE ' + cond)
                        got = ids(rows)
                    elif what == 'UPDATE':
                        _, e = run('%sUPDATE t SET mark = %d WHERE %s' % (before, total, cond))
                        got = ids(must('SELECT id FROM t WHERE mark = %d' % total))
                    elif what == 'DELETE':
                        _, e = run(before + 'DELETE FROM t WHERE ' + cond)
                        got = ALL - ids(must('SELECT id FROM t'))
                        if got:
                            must('DELETE FROM t')
                            fill()
                    else:
                        _, e = run('INSERT INTO copies (id) ' + before + 'SELECT t.id FROM t WHERE ' + cond)
                        got = ids(must('SELECT id FROM copies'))
                        must('DELETE FROM copies')
                    if OUT:
                        OUT.write(json.dumps(dict(source=source, nested=nested, outer=outer, what=what, error=(e or '')[:200] if e and not got else None, right=got == want and not e, got=sorted(got), want=sorted(want), sql=before + cond)) + chr(10))
                    if e and not got:
                        refused[what] += 1
                        if source in PLAIN and nested in MUST_RUN and outer in ('id IN', 'n AND id IN', 'IN', 'OR', '='):
                            broken += 1
                            print('WRONG %-13s REFUSED  | %s | %s | %s | %s' % (' %s ' % what, source, nested, outer, e[:120].replace('\n', ' ')))
                        if os.environ.get('NESTED_ERRORS'):
                            print('error %-13s | %s | %s | %s -> %s' % (what, source, nested, outer, e[:150].replace('\n', ' ')))
                        continue
                    for group, name in (('source', source), ('nested', nested), ('outer', outer)):
                        ran[group][name] += 1
                    if got != want:
                        broken += 1
                        kind = 'TOO MANY' if got - want else 'too few'
                        seen[what, kind] += 1
                        print('WRONG %-13s %-8s | %s | %s | %s | right %s got %s' % (' %s ' % what, kind, source, nested, outer, sorted(want), sorted(got)))
                        if os.environ.get('NESTED_SQL'):
                            print('      ' + cond)
finally:
    s.stop()
    shutil.rmtree(folder, ignore_errors=True)
for group, names in ran.items():
    print('ran, by %s: %s' % (group, dict(names)))
print('refused with an error: %s' % dict(refused))
print('wrong: %s' % {' '.join(k): v for k, v in seen.items()})
print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if broken else 'PASS', total, broken))
sys.exit(1 if broken else 0)
