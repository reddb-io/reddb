# usage: python other_types.py <red executable> [output folder]
# B-402: =, <>, IN and NOT IN on the types that compare_types.py doesn't have, as text, $1 and CAST,
# with and without an index, in SELECT, UPDATE and DELETE. Three rows, the value is always the first one.
import json, os, shutil, sys, tempfile
exe, out = os.path.abspath(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else os.path.join(tempfile.gettempdir(), 'b402-other')
sys.argv = ['compare_types.py', exe, out]
os.environ['B402_PORT'] = '18644'
import compare_types as C
folder = tempfile.mkdtemp(prefix='b402o-')
s = C.Server(folder); s.start()
q = lambda *x: ["'%s'" % v for v in x]
IP, DAYS = q('10.0.0.1', '10.0.0.2', '10.0.0.10'), None
# (type, rows, other spellings of the first value, a value that is none of the type)
T = [('BOOLEAN', ['true', 'false', 'false'], [], None), ('EMAIL', q('a@x.com', 'b@x.com', 'c@x.com'), q('A@X.COM'), None), ('URL', q('https://a.com', 'https://b.com', 'https://c.com'), [], None),
     ('PHONE', q('+5511999990001', '+5511999990002', '+5511999990003'), [], 'abc'), ('PORT', ['80', '443', '5432'], q('80'), 'abc'), ('SEMVER', q('1.2.3', '1.10.0', '2.0.0'), [], 'abc'),
     ('IPADDR', IP, [], 'abc'), ('INET', IP, [], 'abc'), ('IPV4', IP, [], 'abc'), ('IPV6', q('::1', '::2', '::10'), q('0:0:0:0:0:0:0:1'), 'abc'), ('CIDR', q('10.0.0.0/8', '10.1.0.0/16', '10.2.0.0/16'), [], 'abc'),
     ('MACADDR', q('aa:bb:cc:dd:ee:01', 'aa:bb:cc:dd:ee:02', 'aa:bb:cc:dd:ee:03'), q('AA:BB:CC:DD:EE:01'), None), ('COLOR', q('#ff0000', '#00ff00', '#0000ff'), q('#FF0000'), 'abc'),
     ('LATITUDE', ['10.5', '20.5', '30.5'], q('10.5'), 'abc'), ('LONGITUDE', ['10.5', '20.5', '30.5'], q('10.5'), 'abc'), ('COUNTRY2', q('BR', 'US', 'DE'), q('br'), None), ('COUNTRY3', q('BRA', 'USA', 'DEU'), [], None),
     ('CURRENCY', q('BRL', 'USD', 'EUR'), q('brl'), None), ('LANG2', q('pt', 'en', 'de'), q('PT'), None), ('LANG5', q('pt-BR', 'en-US', 'de-DE'), [], None), ('DURATION', ['10000', '20000', '3600000'], q('10000'), 'abc'),
     ("ENUM('new','paid','sent')", q('new', 'paid', 'sent'), [], 'gone'), ('VARCHAR', q('a', 'b', 'c'), [], None), ('VARCHAR(20)', q('a', 'b', 'c'), [], None), ('STRING', q('a', 'b', 'c'), [], None),
     ('SMALLINT', ['1', '2', '3'], q('1') + ['1.0'], 'abc'), ('INTEGER', ['1', '2', '3'], q('1') + ['1.0'], 'abc'), ('UNSIGNED', ['1', '2', '3'], q('1') + ['1.0'], 'abc'), ('BIGSERIAL', ['1', '2', '3'], q('1') + ['1.0'], 'abc'),
     ('BIGINT', ['1', '2', '3'], q('1') + ['1.0'], 'abc'), ('REAL', ['1', '2', '3'], q('1', '1.0') + ['1.0'], 'abc'), ('DOUBLE', ['1.5', '2', '3'], q('1.5', '1.50'), 'abc'), ('DECIMAL_TEXT', q('1.50', '2', '3'), q('1.5') + ['1.5'], 'abc'),
     ('BYTEA', q('a', 'b', 'c'), [], None), ('BLOB', q('a', 'b', 'c'), [], None), ('TEMPERATURE', q('20 C', '30 C', '40 C'), [], 'abc'), ('ASSET_CODE', q('BTC', 'ETH', 'USD'), [], None)]
CONDS = (('=', 'c = {}', False), ('<>', 'c <> {}', True), ('NOT (=)', 'NOT (c = {})', True), ('IN', 'c IN ({}, %s)', False), ('NOT IN', 'c NOT IN ({}, %s)', True), ('NOT IN, one', 'c NOT IN ({})', True))
skipped = []
try:
    for i, (ty, rows, spellings, wrong) in enumerate(T):
        base, plain = ty.split('(')[0], lambda v: v[1:-1] if v[0] == "'" else json.loads(v)
        t = C.Type(ty, ty, [], [], str)
        for setup, make in (('none', None), ('HASH', 'CREATE INDEX %s ON %s (c) USING HASH'), ('BTREE', 'CREATE INDEX %s ON %s (c) USING BTREE')):
            n = 'o%d_%s' % (i, setup.lower())
            insert = lambda ks: s.q('INSERT INTO %s (id, c, mark) VALUES %s' % (n, ', '.join('(%d, %s, 0)' % (k, rows[k - 1]) for k in ks)))[1]
            e = s.q('CREATE TABLE %s (id INT, c %s, mark INT)' % (n, ty))[1] or insert((1, 2)) or make and s.q(make % ('i_' + n, n))[1] or insert((3,))
            if e: skipped.append('%s, %s: %s' % (ty, setup, e[-120:].replace('\n', ' '))); continue
            forms = [('text' if v[0] == "'" else 'number', v, None, 1) for v in [rows[0]] + spellings]
            forms += [('$1, ' + f, v, [plain(v)], 1) for f, v, _, _ in list(forms)]
            if base != 'ENUM': forms.append(('CAST($1)', rows[0], [str(plain(rows[0])).lower() if base == 'BOOLEAN' else str(plain(rows[0]))], 1))
            if wrong: forms += [('not a value', "'%s'" % wrong, None, None), ('$1, not a value', "'%s'" % wrong, [wrong], None)]
            for form, lit, params, key in forms:
                sql = 'CAST($1 AS %s)' % base if form == 'CAST($1)' else '$1' if params else lit
                for op, cond, negated in CONDS:
                    first = {1} if key else set()
                    if '%s' in cond: cond, first = cond % rows[1], first | {2}
                    same = {k for k in (1, 2, 3) if rows[k - 1] in [rows[f - 1] for f in first]}
                    want = {1, 2, 3} - same if negated else same
                    probe = (form, lit, None, key or C.INVALID)
                    if not key: want = set()
                    where = cond.format(sql)
                    also = {2} if not key and op == 'IN' else frozenset()
                    r, e = s.q('SELECT id FROM %s WHERE %s' % (n, where), params)
                    C.record(t, 'other types', 'SELECT', setup, op, probe, 'literal' if not params else '$1', where, want, C.ids(r) if r is not None else None, e, frozenset(), also)
                    _, e = s.q('UPDATE %s SET mark = 1 WHERE %s' % (n, where), params)
                    got = C.ids(s.must('SELECT id FROM %s WHERE mark = 1' % n)); s.must('UPDATE %s SET mark = 0 WHERE id > 0' % n)
                    C.record(t, 'other types', 'UPDATE', setup, op, probe, 'literal' if not params else '$1', where, want, got, None if got else e, frozenset(), also)
                    _, e = s.q('DELETE FROM %s WHERE %s' % (n, where), params)
                    gone = {1, 2, 3} - C.ids(s.must('SELECT id FROM %s WHERE id > 0' % n))
                    if gone: insert(sorted(gone))
                    C.record(t, 'other types', 'DELETE', setup, op, probe, 'literal' if not params else '$1', where, want, gone, None if gone else e, frozenset(), also)
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
by = {}
for r in C.RESULTS: by.setdefault(r['type'], {}).setdefault(r['verdict'], []).append(r)
for n, v in by.items():
    e = (v.get('wrong') or v.get('invalid') or v.get('refused') or [None])[0]
    print('%-26s %-45s %s' % (n, '  '.join('%s %d' % (k, len(x)) for k, x in sorted(v.items())), 'e.g. %s %s (%s, %s): %s' % (e['statement'], e['sql'], e['form'], e['setup'], (e['error'] or 'missing %s extra %s' % (e['missing'], e['extra']))[-90:]) if e else ''))
for x in skipped: print('NOT CHECKED', x)
os.makedirs(out, exist_ok=True)
with open(os.path.join(out, 'results.jsonl'), 'w', encoding='utf-8') as f:
    for r in C.RESULTS:
        if r['verdict'] != 'ok': f.write(json.dumps(r) + '\n')
bad = sum(r['verdict'] in ('wrong', 'invalid') for r in C.RESULTS)
print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', len(C.RESULTS), bad))
sys.exit(1 if bad else 0)
