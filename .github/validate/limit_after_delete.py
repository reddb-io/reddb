# usage: python limit_after_delete.py <red executable>
# B-410: do deleted or changed rows count towards LIMIT when one indexed condition is the whole WHERE?
import os, shutil, sys, tempfile, time
exe = sys.argv[1]
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = '18630'
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_types as C
folder = tempfile.mkdtemp(prefix='b410d-')
s = C.Server(folder); s.start()
bad = total = 0
INDEX = {'no index': None, 'BTREE': 'CREATE INDEX %s ON %s (n) USING BTREE', 'UNIQUE': 'CREATE UNIQUE INDEX %s ON %s (n)', 'HASH': 'CREATE INDEX %s ON %s (n) USING HASH', 'CONCURRENTLY': 'CREATE INDEX CONCURRENTLY %s ON %s (n)'}
live = {}
def check(when):
    global bad, total
    for name in INDEX:
        for change in ('delete', 'update', 'both'):
            t = 'j_%s_%s' % (name.replace(' ', '').lower(), change)
            now = live[t]
            for cond, f in (('n >= 0', lambda n: n >= 0), ('n > 10', lambda n: n > 10), ('n BETWEEN 10 AND 600', lambda n: 10 <= n <= 600), ('n >= 0 AND n < 700', lambda n: 0 <= n < 700), ('n IN (1, 2, 3, 700, 701)', lambda n: n in (1, 2, 3, 700, 701))):
                want = {i for i, n in now.items() if f(n)}
                for tail, limit in ((' LIMIT 1', 1), (' LIMIT 10', 10), (' LIMIT 300', 300), (' ORDER BY id LIMIT 10', 10), (' LIMIT 10 OFFSET 2', None)):
                    rows, e = s.q('SELECT id FROM %s WHERE %s%s -- %d' % (t, cond, tail, total))
                    got = C.ids(rows or []); total += 1
                    size = min(limit, len(want)) if limit else max(0, min(10, len(want) - 2))
                    if e or len(rows) != size or not got <= want:
                        bad += 1
                        print('WRONG %-22s %-13s %-7s %-26s%-22s %s of %d' % (when, name, change, cond, tail, e or len(rows), size))
try:
    for name, ddl in INDEX.items():
        for change in ('delete', 'update', 'both'):
            t = 'j_%s_%s' % (name.replace(' ', '').lower(), change)
            s.must('CREATE TABLE %s (id INT, n INT)' % t)
            s.must('INSERT INTO %s (id, n) VALUES %s' % (t, ', '.join('(%d, %d)' % (i, i) for i in range(1000))))
            if ddl: s.must(ddl % ('x_' + t, t))
            if change != 'delete':
                s.must('UPDATE %s SET n = n + 5000 WHERE id < %d' % (t, 500 if change == 'update' else 1))
            if change != 'update':
                s.must('DELETE FROM %s WHERE id < 500' % t)
            live[t] = {i: (i if i >= 500 else i + 5000) for i in range(0 if change == 'update' else 500, 1000)}
    check('right after')
    time.sleep(8)
    check('8 s later')
    s.restart_from_disk()
    check('after a restart')
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', total, bad))
sys.exit(1 if bad else 0)
