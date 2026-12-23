# usage: python limits.py <red executable>
# B-410: LIMIT with several indexes. Expected rows from Python, for every kind of index.
import os, re, shutil, sys, tempfile, collections
sys.dont_write_bytecode = True
exe = sys.argv[1]
sys.argv = [sys.argv[0], exe, os.path.join(tempfile.gettempdir(), 'unused'), 'none']
os.environ.setdefault('B402_PORT', '18607')
import compare_types as c

N = 3000
rows = [dict(id=i, a=i, b=N - i, c=i % 50, d=i % 7, e=i % 3) for i in range(N)]
CONDS = ['a > 1', 'a > 1 AND b < 2990', 'a > 1 AND b < 2990 AND c = 3', 'c = 3 AND a > 1 AND b < 2990', 'a > 1 AND c = 3',
         'd = 3 AND a > 5', 'd = 3 AND a > 5 AND c = 3', 'a > 5 AND c = 3 AND d = 3', 'd = 3 AND e = 1 AND a > 5', 'd = 3 AND e = 1 AND a > 5 AND c = 3',
         'd IN (1, 3) AND a > 5 AND c = 3', 'a BETWEEN 1 AND 2900 AND d = 3 AND c = 3', 'a IN (3, 53, 54, 103, 153) AND b > 5 AND c = 3', 'd = 3 AND c = 3']
KINDS = {'BTREE': 'CREATE INDEX %s ON %s (%s) USING BTREE', 'UNIQUE': 'CREATE UNIQUE INDEX %s ON %s (%s)', 'HASH': 'CREATE INDEX %s ON %s (%s) USING HASH',
         'CONCURRENTLY': 'CREATE INDEX CONCURRENTLY %s ON %s (%s)'}
TABLES = {'no index': [], 'BTREE a, BTREE b': [('BTREE', 'a'), ('BTREE', 'b')], 'UNIQUE a, UNIQUE b': [('UNIQUE', 'a'), ('UNIQUE', 'b')],
          'HASH d, BTREE a': [('HASH', 'd'), ('BTREE', 'a')], 'HASH d, HASH e, BTREE a': [('HASH', 'd'), ('HASH', 'e'), ('BTREE', 'a')], 'HASH d, HASH c': [('HASH', 'd'), ('HASH', 'c')],
          'BTREE (d, a)': [('BTREE', 'd, a')], 'BTREE (d, e, a)': [('BTREE', 'd, e, a')], 'BTREE a': [('BTREE', 'a')],
          'CONCURRENTLY a, b': [('CONCURRENTLY', 'a'), ('CONCURRENTLY', 'b')], 'CONCURRENTLY (d, a)': [('CONCURRENTLY', 'd, a')], 'CONCURRENTLY (d, e, a)': [('CONCURRENTLY', 'd, e, a')]}
WINDOWS = {'LIMIT 10': (10, 0, None), 'LIMIT 10 OFFSET 5': (10, 5, None), 'ORDER BY id LIMIT 10': (10, 0, 'id'), 'ORDER BY a DESC LIMIT 10 OFFSET 5': (10, 5, '-a'), 'ORDER BY c, id LIMIT 10': (10, 0, 'c')}

def matches(cond):
    e = re.sub(r'(\w) BETWEEN (\d+) AND (\d+)', r'\2 <= \1 <= \3', cond)
    e = re.sub(r'(?<![<>])= ', '== ', e).replace(' <== ', ' <= ').replace('AND', 'and').replace('IN', 'in')
    return [r for r in rows if eval(e, {}, r)]

bad = collections.OrderedDict(); total = 0
def check(s, when):
    global total
    for t, (name, _) in enumerate(TABLES.items()):
        for cond in CONDS:
            hit = matches(cond)
            for w, (limit, offset, order) in WINDOWS.items():
                got, error = s.q('SELECT id FROM t%d WHERE %s %s' % (t, cond, w)); total += 1
                found = [int(r['id']) for r in got] if got is not None else None
                if order:
                    ranked = sorted(hit, key=(lambda r: -r['a']) if order == '-a' else (lambda r: (r['c'], r['id'])) if order == 'c' else (lambda r: r['id']))
                    right = found == [r['id'] for r in ranked[offset:offset + limit]]
                else:
                    ok = {r['id'] for r in hit}
                    right = found is not None and len(found) == len(set(found)) == min(limit, max(0, len(hit) - offset)) and set(found) <= ok
                if not right:
                    bad.setdefault((when, name, w), []).append('%s -> %s of %d' % (cond, error or len(found), min(limit, max(0, len(hit) - offset))))

folder = tempfile.mkdtemp(prefix='limits-'); s = c.Server(folder); s.start()
try:
    for t, (name, indexes) in enumerate(TABLES.items()):
        s.must('CREATE TABLE t%d (id INTEGER, a INTEGER, b INTEGER, c INTEGER, d INTEGER, e INTEGER)' % t)
        for i in range(0, N, 500):
            s.must('INSERT INTO t%d (id, a, b, c, d, e) VALUES %s' % (t, ', '.join('(%(id)d, %(a)d, %(b)d, %(c)d, %(d)d, %(e)d)' % r for r in rows[i:i + 500])))
        for n, (kind, columns) in enumerate(indexes):
            s.must(KINDS[kind] % ('x%d_%d' % (t, n), 't%d' % t, columns))
    check(s, 'before a restart')
    s.restart_from_disk()
    check(s, 'after a restart')
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
for (when, name, w), v in bad.items():
    print('%-17s %-24s %-32s wrong %2d of %d, e.g. %s' % (when, name, w, len(v), len(CONDS), v[0]))
print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', total, sum(map(len, bad.values()))))
sys.exit(1 if bad else 0)
