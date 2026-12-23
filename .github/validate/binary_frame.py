# usage: python binary_frame.py <red executable>
# Reads through the binary query frame of RedWire (0x07), which has its own short path
# (wire/query_direct.rs). The same statement over HTTP and the rows from Python are the comparison.
import asyncio, os, shutil, struct, sys, tempfile, types
HERE = os.path.dirname(os.path.abspath(__file__))
exe = sys.argv[1]
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = '18628'
sys.path[:0] = [HERE, os.path.join(HERE, 'pydrv')]
sys.modules['httpx'] = types.SimpleNamespace(AsyncClient=object, HTTPError=Exception)
import compare_types as C
from reddb_asyncio.redwire import Frame, RedwireClient, RedwireOptions
import subprocess
WIRE = 18629
real = subprocess.Popen
C.subprocess.Popen = lambda args, **k: real(args + ['--wire-bind', '127.0.0.1:%d' % WIRE], **k)
bad = total = 0


async def ask(db, sql):
    client = db
    r = await client._round_trip(Frame(kind=0x07, correlation_id=client._corr(), payload=sql.encode()))
    b = r.payload
    if r.kind == 0x03:
        return 'error ' + b.decode('utf-8', 'replace')[:120]
    n, pos = struct.unpack_from('<H', b, 0)[0], 2
    for _ in range(n):
        pos += 2 + struct.unpack_from('<H', b, pos)[0]
    rows, pos = struct.unpack_from('<I', b, pos)[0], pos + 4
    if not rows:
        return []
    size = (len(b) - pos) // rows
    assert size == 9 and n == 1, (n, rows, len(b) - pos, b[pos:pos + 30])
    return sorted(struct.unpack_from('<q', b, pos + i * size + 1)[0] for i in range(rows))


async def compare(s, db, what, sql, want, limit=None):
    global bad, total
    total += 1
    got = await ask(db, sql)
    web, error = s.q(sql + ' ')
    web = 'error ' + error[:100] if error else sorted(C.ids(web))
    ok = lambda g: g == want if limit is None else not isinstance(g, str) and len(g) == len(set(g)) == min(limit, len(want)) and set(g) <= set(want)
    if not ok(got):
        bad += 1
        short = lambda x: x if isinstance(x, str) else '%d rows %s' % (len(x), x[:6])
        print('WRONG %-34s %-66s binary %s | HTTP %s | right %s' % (what, sql, short(got), 'the same' if web == got else short(web), short(want)))


COLS = {'INT': ['-3', '7', '10', '100'], 'BIGINT': ['-3', '7', '10', '100'], 'FLOAT': ['-3.0', '7.0', '10.0', '7.5'], 'DECIMAL': ["'-3'", "'7.00'", "'10'", "'7.5'"], 'NUMERIC(14,2)': ["'-3'", "'7'", "'10'", "'7.5'"],
        'DATE': ["'1969-12-29'", "'1970-01-08'", "'1970-01-11'", "'1970-04-11'"], 'TIMESTAMP': ["'1969-12-31 23:59:57'", "'1970-01-01 00:00:07'", "'1970-01-01 00:00:10'", "'1970-01-01 00:01:40'"],
        'UNSIGNED': ['3', '7', '10', '100'], 'PORT': ['3', '7', '10', '100']}
NUM = {'INT': [-3, 7, 10, 100], 'BIGINT': [-3, 7, 10, 100], 'FLOAT': [-3, 7, 10, 7.5], 'DECIMAL': [-3, 7, 10, 7.5], 'NUMERIC(14,2)': [-3, 7, 10, 7.5], 'DATE': [-3, 7, 10, 100],
       'TIMESTAMP': [-3, 7, 10, 100], 'UNSIGNED': [3, 7, 10, 100], 'PORT': [3, 7, 10, 100]}


async def main():
    folder = tempfile.mkdtemp(prefix='b402b-')
    s = C.Server(folder)
    s.start()
    db = await RedwireClient.connect(RedwireOptions('127.0.0.1', WIRE))
    try:
        for t, vals in COLS.items():
            for index in ('no index', 'HASH', 'BTREE'):
                n = 'b_%s_%s' % (t.split('(')[0].lower(), index.replace(' ', '').lower())
                s.must('CREATE TABLE %s (id INTEGER, c %s, tag TEXT)' % (n, t))
                s.must('INSERT INTO %s (id, c, tag) VALUES %s' % (n, ', '.join("(%d, %s, 'x')" % (i + 1, v) for i, v in enumerate(vals))))
                if index != 'no index':
                    s.must('CREATE INDEX i_%s ON %s (c) USING %s' % (n, n, index))
                    s.must('CREATE INDEX j_%s ON %s (tag) USING HASH' % (n, n))
                hit = lambda f: [i + 1 for i, v in enumerate(NUM[t]) if f(v)]
                for cond, f in (('c = 7', lambda v: v == 7), ('c = 10', lambda v: v == 10), ('c = 8', lambda v: v == 8), ('c BETWEEN 1 AND 50', lambda v: 1 <= v <= 50), ('c > 7', lambda v: v > 7), ('c < 9', lambda v: v < 9),
                                ("tag = 'x' AND c > 7", lambda v: v > 7), ('c IN (7, 10)', lambda v: v in (7, 10)), ('c NOT IN (7, 10)', lambda v: v not in (7, 10)), ('c <> 7', lambda v: v != 7)):
                    await compare(s, db, '%s, %s' % (t, index), 'SELECT id FROM %s WHERE %s' % (n, cond), hit(f))
        # LIMIT with rows that moved or were deleted after the index was made
        rows = {i: i for i in range(2000)}
        for index in ('no index', 'BTREE', 'HASH'):
            n = 'l_' + index.replace(' ', '').lower()
            s.must('CREATE TABLE %s (id INTEGER, a INTEGER, g INTEGER)' % n)
            for i in range(0, 2000, 500):
                s.must('INSERT INTO %s (id, a, g) VALUES %s' % (n, ', '.join('(%d, %d, %d)' % (k, k, k % 4) for k in range(i, i + 500))))
            if index != 'no index':
                s.must('CREATE INDEX i_%s ON %s (a) USING %s' % (n, n, index)); s.must('CREATE INDEX g_%s ON %s (g) USING HASH' % (n, n))
            s.must('UPDATE %s SET a = a + 5000 WHERE id BETWEEN 100 AND 160' % n)
            s.must('DELETE FROM %s WHERE id BETWEEN 200 AND 260' % n)
            now = {k: (v + 5000 if 100 <= k <= 160 else v) for k, v in rows.items() if not 200 <= k <= 260}
            for cond, f in (('a >= 90', lambda k, v: v >= 90), ('a > 195', lambda k, v: v > 195), ('a BETWEEN 90 AND 170', lambda k, v: 90 <= v <= 170), ('a BETWEEN 195 AND 265', lambda k, v: 195 <= v <= 265),
                            ('a >= 90 AND g = 3', lambda k, v: v >= 90 and k % 4 == 3), ('g = 3 AND a >= 1900', lambda k, v: v >= 1900 and k % 4 == 3), ('g = 3', lambda k, v: k % 4 == 3), ('a >= 5000', lambda k, v: v >= 5000)):
                want = [k for k, v in now.items() if f(k, v)]
                for limit in (5, 30, 100):
                    await compare(s, db, 'LIMIT, ' + index, 'SELECT id FROM %s WHERE %s LIMIT %d' % (n, cond, limit), want, limit)
    finally:
        await db.close()
        s.stop()
        shutil.rmtree(folder, ignore_errors=True)
    print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', total, bad))
    return 1 if bad else 0

sys.exit(asyncio.run(main()))
