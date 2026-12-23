# usage: python not_in.py <red executable> [type,type]
#
# B-402, the open part: can a DELETE with NOT IN, NOT EXISTS, another table or an
# expression delete rows that it shouldn't? Expected rows are computed in Python.
# Prints one line per type and shape: ok, refused (an error, nothing changed),
# misses rows (safe), or DELETES TOO MANY.
import collections, os, shutil, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
args = sys.argv[1:]
sys.argv = ['compare_types.py', args[0], os.path.join(tempfile.gettempdir(), 'unused')] + args[1:2]
os.environ.setdefault('B402_PORT', '18604')
sys.path.insert(0, HERE)
import compare_types as C
D = C.D

# The other table's column: same values in another type.
OTHER = {
    'date': [('DATE', lambda k: k), ('TIMESTAMP', lambda k: k), ('TIMESTAMPTZ', lambda k: k), ('TEXT', None)],
    'timestamp': [('TIMESTAMP', None), ('TIMESTAMPTZ', None), ('TIMESTAMP_MS', None), ('TEXT', None), ('INT', 1)],
    'timestamptz': [('TIMESTAMPTZ', None), ('TIMESTAMP', None), ('TIMESTAMP_MS', None), ('TEXT', None), ('INT', 1000)],
    'timestamp_ms': [('TIMESTAMP_MS', None), ('TIMESTAMP', None), ('TEXT', None)],
    'decimal': [('DECIMAL', None), ('INT', 1), ('FLOAT', 1), ('BIGINT', 1), ('TEXT', None)],
    'numeric': [('NUMERIC(14,2)', None), ('INT', 1), ('FLOAT', 1), ('TEXT', None)],
    'money': [('MONEY', None), ('TEXT', None)],
    'int': [('INT', 1), ('DECIMAL', None), ('FLOAT', 1), ('BIGINT', 1), ('TEXT', None)],
    'bigint': [('BIGINT', 1), ('INT', 1), ('DECIMAL', None), ('TEXT', None)],
    'float': [('FLOAT', 1), ('INT', 1), ('DECIMAL', None), ('TEXT', None)],
    'time': [('TIME', None), ('TEXT', None)],
    'uuid': [('UUID', None), ('TEXT', None)],
    'text': [('TEXT', None)],
    'enum': [(next(t.sql for t in C.TYPES if t.name == 'enum'), None), ('TEXT', None)],
}
WHOLE = lambda k: k == int(k)


def pick(t, column):
    """Two values that both column types can hold: (id, SQL for the other table, key)."""
    rows = [r for r in C.values_of(t, None) if r[2] is not None]
    if t.name == 'date':
        rows = [r for r in rows if r[1] in ("'1999-12-31'", "'2025-06-01'")]
        return [(i, s if column == 'DATE' else s if column == 'TEXT' else s[:-1] + ('T00:00:00Z' if column == 'TIMESTAMPTZ' else ' 00:00:00') + "'", k) for i, s, k in rows]
    if t.name.startswith('timestamp'):
        rows = [r for r in rows if '2025-06-01' in r[1] and ':00:00' in r[1] and '.500' not in r[1] or '2001-09-09' in r[1] and ':40' in r[1]]
        out = []
        for i, s, k in rows:
            if column in ('INT', 'BIGINT'):
                s = str(int(k))
            elif column == 'TIMESTAMP':
                s = s.replace('T', ' ').replace('Z', '')
            elif column in ('TIMESTAMPTZ', 'TIMESTAMP_MS'):
                s = "'" + s.strip("'").replace(' ', 'T').rstrip('Z') + "Z'"
            out.append((i, s, k))
        return out
    if t.name in ('decimal', 'numeric', 'int', 'bigint', 'float'):
        rows = [r for r in rows if r[2] in (7, 10)]
        return [(i, C.quote(int(k)) if column in ('TEXT', 'DECIMAL', 'NUMERIC(14,2)') else str(int(k)), k) for i, s, k in rows]
    return [rows[1], rows[3]]


def run():
    seen = collections.OrderedDict()
    for t in C.TYPES:
        folder = tempfile.mkdtemp(prefix='b402n-')
        s = C.Server(folder)
        s.start()
        try:
            rows = C.values_of(t, None)
            everything = {r[0] for r in rows}
            nulls = {r[0] for r in rows if r[2] is None}
            for setup in ('none', 'BTREE before', 'HASH before'):
                name = C.build(s, t, setup, 'n')

                def check(shape, sql, params, want):
                    _, error = s.q(sql, params)
                    left = C.ids(s.must('SELECT id FROM %s WHERE id > 0' % name))
                    gone = everything - left
                    if gone:
                        C.insert(s, name, C.values_of(t, gone))
                    extra, missing = gone - want - nulls, want - gone
                    word = ('DELETES TOO MANY' if extra else 'refused' if error else 'misses rows' if missing else
                            'ok, but deletes NULL' if gone & nulls else 'ok')
                    seen.setdefault((t.name, shape, word), []).append((setup, sql, params, sorted(extra), sorted(missing), error))

                p = [x for x in t.probes if x[3] not in (C.INVALID, C.NULL)]
                for form in dict.fromkeys(x[0] for x in p):
                    a = next(x for x in p if x[0] == form)
                    b = C.second_of(t, a)
                    keys, out = (a[3], b[3]), lambda ks: {i for i, _, k in rows if k is not None and k not in ks}
                    less = {i for i, _, k in rows if k is not None and k < a[3]}
                    both, one = out(keys), out(keys[:1])
                    lit = 'DELETE FROM %s WHERE ' % name
                    check('NOT IN (a, b) | ' + form, lit + 'c NOT IN (%s, %s)' % (a[1], b[1]), None, both)
                    check('NOT IN ($1, b) | ' + form, lit + 'c NOT IN ($1, %s)' % b[1], [a[2]], both)
                    check('NOT IN ($1, $2) | ' + form, lit + 'c NOT IN ($1, $2)', [a[2], b[2]], both)
                    check('NOT (c IN ($1, $2)) | ' + form, lit + 'NOT (c IN ($1, $2))', [a[2], b[2]], both)
                    check('<> $1 | ' + form, lit + 'c <> $1', [a[2]], one)
                    check('COALESCE(c, c) <> a | ' + form, lit + 'COALESCE(c, c) <> %s' % a[1], None, one)
                    check('COALESCE(c, c) NOT IN | ' + form, lit + 'COALESCE(c, c) NOT IN (%s, %s)' % (a[1], b[1]), None, both)
                    check('COALESCE(c, c) < a | ' + form, lit + 'COALESCE(c, c) < %s' % a[1], None, less)
                    check('(c = a) = false | ' + form, lit + '(c = %s) = false' % a[1], None, one)
                    check('(c < a) = true | ' + form, lit + '(c < %s) = true' % a[1], None, less)
                    check('CASE = | ' + form, lit + 'CASE WHEN c = %s THEN 1 ELSE 0 END = 0' % a[1], None, one)
                    check('CASE < | ' + form, lit + 'CASE WHEN c < %s THEN 1 ELSE 0 END = 1' % a[1], None, less)
                    s.q('CREATE TABLE all_ids_%s (oid INTEGER)' % name)
                    if not s.must('SELECT oid FROM all_ids_%s LIMIT 1' % name):
                        s.must('INSERT INTO all_ids_%s (oid) VALUES %s' % (name, ', '.join('(%d)' % i for i in everything)))
                    use = 'DELETE FROM %s USING all_ids_%s WHERE %s.id = all_ids_%s.oid AND ' % (name, name, name, name)
                    check('USING, < a | ' + form, use + '%s.c < %s' % (name, a[1]), None, less)
                    check('USING, <> a | ' + form, use + '%s.c <> %s' % (name, a[1]), None, one)
                    check('USING, NOT IN | ' + form, use + '%s.c NOT IN (%s, %s)' % (name, a[1], b[1]), None, both)
                for column, _ in OTHER[t.name]:
                    chosen = pick(t, column)
                    other = 'q_%s_%s_%s' % (t.name, setup.replace(' ', ''), column.split('(')[0].lower())
                    s.must('CREATE TABLE %s (oid INTEGER, y %s)' % (other, column))
                    s.must('INSERT INTO %s (oid, y) VALUES %s' % (other, ', '.join('(%d, %s)' % (i, v) for i, v, _ in chosen)))
                    keys = {k for _, _, k in chosen}
                    want = {i for i, _, k in rows if k is not None and k not in keys}
                    inside = {i for i, _, k in rows if k in keys}
                    check('NOT IN (SELECT %s)' % column, 'DELETE FROM %s WHERE c NOT IN (SELECT y FROM %s)' % (name, other), None, want)
                    check('IN (SELECT %s)' % column, 'DELETE FROM %s WHERE c IN (SELECT y FROM %s)' % (name, other), None, inside)
                    check('NOT EXISTS (%s)' % column, 'DELETE FROM %s WHERE NOT EXISTS (SELECT 1 FROM %s WHERE %s.y = %s.c)' % (name, other, other, name), None, want)
                    check('USING, = (%s)' % column, 'DELETE FROM %s USING %s WHERE %s.c = %s.y' % (name, other, name, other), None, inside)
                    check('USING, <> (%s)' % column, 'DELETE FROM %s USING %s WHERE %s.id = %s.oid AND %s.c <> %s.y' % (name, other, name, other, name, other), None, set())
                    one = chosen[0]
                    check('<> (SELECT %s)' % column, 'DELETE FROM %s WHERE c <> (SELECT y FROM %s WHERE oid = %d)' % (name, other, one[0]), None,
                          {i for i, _, k in rows if k is not None and k != one[2]})
        finally:
            s.stop()
            shutil.rmtree(folder, ignore_errors=True)
        print(t.name, 'done', flush=True)
    bad = 0
    for word in ('DELETES TOO MANY', 'misses rows', 'refused'):
        print('\n== ' + word)
        for (name, shape, w), hits in seen.items():
            if w == word:
                bad += word == 'DELETES TOO MANY'
                _, sql, params, extra, missing, error = hits[0]
                setups = ','.join(dict.fromkeys(h[0].split()[0] for h in hits))
                print('%-12s %-46s [%s] %s%s' % (name, shape, setups, sql if word == 'DELETES TOO MANY' else '',
                      ' %s extra %s' % (params or '', extra) if extra else ' ' + (error or 'missing %s' % missing)[:110]))
    print('\nTotals:', dict(collections.Counter(w for (_, _, w), h in seen.items() for _ in h)))
    print('RESULT: %s' % ('FAIL, %d shapes delete rows they should not' % bad if bad else 'PASS, no extra row deleted'))
    return 1 if bad else 0


sys.exit(run())
