# usage: python delete_by_id.py <red executable>
# Is "read the ids, then DELETE ... WHERE id IN (...)" safe? INT, BIGINT, UUID and TEXT ids, every kind of
# index, rows from before and after the index and after a restart, as text and with parameters.
import os, shutil, sys, tempfile
exe = os.path.abspath(sys.argv[1])
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = '18646'
import compare_types as C
folder = tempfile.mkdtemp(prefix='bid-')
s = C.Server(folder); s.start()
uuid = lambda i: "'%08x-0000-4000-8000-%012x'" % (i * 7919, i)
IDS = {'INT': str, 'BIGINT': lambda i: str(9007199254740993 + i), 'UUID': uuid, 'TEXT': lambda i: "'k%d'" % i}
KEYS = {'none': None, 'PRIMARY KEY': None, 'UNIQUE column': None, 'BTREE first': 'CREATE INDEX %s ON %s (id) USING BTREE', 'BTREE middle': 'CREATE INDEX %s ON %s (id) USING BTREE', 'UNIQUE middle': 'CREATE UNIQUE INDEX %s ON %s (id)',
        'HASH middle': 'CREATE INDEX %s ON %s (id) USING HASH', 'BTREE after restart': 'CREATE INDEX %s ON %s (id) USING BTREE', 'HASH after restart': 'CREATE INDEX %s ON %s (id) USING HASH'}
SHAPES = {'one id': [[3]], 'IN, 2 ids': [[5, 27]], 'IN, 6 ids': [[1, 9, 14, 22, 30, 36]], 'IN, 20 ids': [list(range(2, 40, 2))], 'IN, one id': [[8]]}
tables, bad, total = [], {}, 0
def insert(n, f, ids): s.must('INSERT INTO %s (id, nr, mark) VALUES %s' % (n, ', '.join('(%s, %d, 0)' % (f(i), i) for i in ids)))
def check(when, n, ty, key, f, live):
    global total
    for what, groups in SHAPES.items():
        for how in ('text', '$1'):
            for ids in groups:
                for st in ('SELECT nr FROM %s WHERE ', 'UPDATE %s SET mark = 1 WHERE ', 'DELETE FROM %s WHERE '):
                    raw = [int(f(i)) if f(i)[0] != "'" else f(i)[1:-1] for i in ids]
                    vals = ['$%d' % (k + 1) for k in range(len(ids))] if how == '$1' else [f(i) for i in ids]
                    where = 'id = ' + vals[0] if what == 'one id' else 'id IN (%s)' % ', '.join(vals)
                    r, e = s.q(st % n + where, raw if how == '$1' else None); total += 1
                    if st.startswith('SELECT'): got = {int(x['nr']) for x in r or []}
                    elif st.startswith('UPDATE'):
                        got = {int(x['nr']) for x in s.must('SELECT nr FROM %s WHERE mark = 1' % n)}; s.must('UPDATE %s SET mark = 0 WHERE nr >= 0' % n)
                    else:
                        got = live - {int(x['nr']) for x in s.must('SELECT nr FROM %s WHERE nr >= 0' % n)}
                        if got: insert(n, f, sorted(got))
                    if e or got != set(ids) & live:
                        k = (st.split()[0], 'id =' if what == 'one id' else 'IN', ty, key)
                        bad.setdefault(k, []).append('%s, %s: %s, %s' % (when, where[:60], how, e[-80:] if e else 'missing %s, too many %s' % (sorted(set(ids) - got), sorted(got - set(ids)))))
try:
    for ty, f in IDS.items():
        for key, ddl in KEYS.items():
            n = ('i_%s_%s' % (ty, key)).replace(' ', '_').lower()
            s.must('CREATE TABLE %s (id %s%s, nr INT, mark INT)' % (n, ty, {'PRIMARY KEY': ' PRIMARY KEY', 'UNIQUE column': ' UNIQUE'}.get(key, '')))
            if key.endswith('first'): s.must(ddl % ('x_' + n, n))
            insert(n, f, range(20))
            if key.endswith('middle'): s.must(ddl % ('x_' + n, n))
            if not key.endswith('restart'): insert(n, f, range(20, 40))
            tables.append((n, ty, key, f, ddl))
    for n, ty, key, f, ddl in tables:
        if not key.endswith('restart'): check('before a restart', n, ty, key, f, set(range(40)))
    s.restart_from_disk()
    for n, ty, key, f, ddl in tables:
        if key.endswith('restart'): s.must(ddl % ('x_' + n, n)); insert(n, f, range(20, 40))
        check('after a restart', n, ty, key, f, set(range(40)))
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
for k, v in bad.items(): print('WRONG %-7s %-5s %-7s %-20s %3d times, e.g. %s' % (k + (len(v), v[0])))
print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', total, sum(map(len, bad.values()))))
sys.exit(1 if bad else 0)
