# usage: python compare_types.py <red executable> <output folder> [only-type,only-type]
#
# B-402 / B-404: does every condition find the right rows, for every column type?
# The expected rows are computed here with datetime and decimal, never by RedDB.
#
# Prints PASS or FAIL per type and index order. Exit code: 0 all passed, 1 not.
# summary.txt and results.jsonl in the output folder have the details.
#
# Upgrade test: B402_OLD_EXE=<older red> makes the folder with the older version and
# checks it with the new one. B402_OLD_STOP=checkpoint (default) or kill.
# gate.py runs everything and leaves out the accepted failures.
#
# Results per check:
#   ok       the right rows
#   refused  an error for a valid value, nothing was read or changed: safe, but listed
#   wrong    missing or extra rows
#   null     compared with NULL, or only rows with NULL differ (known: B-382, B-383)
#   invalid  a value that isn't of the column's type matched rows (an error is right)
#   index    right without an index, wrong with one (known: B-404)
import collections, ctypes, datetime as dt, decimal, http.client, itertools, json, os, re, shutil, subprocess, sys, tempfile, time

EXE, OUT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
ONLY = set(sys.argv[3].split(',')) if len(sys.argv) > 3 else None
PORT = int(os.environ.get('B402_PORT', '18602'))
OLD_EXE, OLD_STOP = os.environ.get('B402_OLD_EXE'), os.environ.get('B402_OLD_STOP', 'checkpoint')
D = decimal.Decimal
UTC = dt.timezone.utc
INVALID, NULL = 'invalid', 'null'
EPOCH = dt.datetime(1970, 1, 1, tzinfo=UTC)


# ---------------------------------------------------------------- server
class Server:
    def __init__(self, folder):
        self.folder, self.conn, self.proc, self.count = folder, None, None, 0
        self.exe = EXE

    def start(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith('RED')}
        args = [self.exe, 'server', '--path', os.path.join(self.folder, 'a.rdb'), '--http',
                '--http-bind', '127.0.0.1:%d' % PORT, '--no-log-file']
        flags = 0x4000 if os.name == 'nt' else 0  # below normal priority
        self.proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                     env=env, creationflags=flags)
        if os.name == 'nt':
            ctypes.windll.kernel32.SetProcessAffinityMask(int(self.proc._handle), 3)
        for _ in range(300):
            try:
                self.http('GET', '/health')
                return
            except Exception:
                self.conn = None
                time.sleep(.1)
        raise SystemExit('the server did not start')

    def http(self, method, path, body=None):
        if self.conn is None:
            self.conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=120)
        self.conn.request(method, path, body, {'content-type': 'application/json'})
        r = self.conn.getresponse()
        return r.status, r.read()

    def q(self, sql, params=None):
        """The records, or the error text."""
        self.count += 1
        if os.environ.get('NO_COMMENT'):  # the ' -- 12' of the other scripts sends a statement down another path (B-476)
            sql = re.sub(r' -- \d+$', '', sql)
        body = {'query': sql}
        if params is not None:
            body['params'] = params
        status, raw = self.http('POST', '/query', json.dumps(body))
        data = json.loads(raw)
        if status != 200:
            return None, str(data.get('error', data))[:300]
        return [x['values'] for x in (data.get('result') or {}).get('records', [])], None

    def must(self, sql, params=None):
        rows, error = self.q(sql, params)
        if error:
            raise SystemExit('%s\n -> %s' % (sql[:300], error))
        return rows

    def stop(self):
        self.proc.terminate()
        self.proc.wait()
        self.conn = None

    def restart_with(self, exe, checkpoint):
        if checkpoint:
            self.exe = exe
            return self.restart_from_disk()
        self.stop()  # like a power cut: the new version reads the log of the old one
        self.exe = exe
        self.start()

    def restart_from_disk(self):
        status, raw = self.http('POST', '/checkpoint', '{}')
        if status != 200:
            raise SystemExit('checkpoint: %r' % raw[:200])
        self.stop()
        self.start()


# ---------------------------------------------------------------- types
def when(text):
    x = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
    return x if x.tzinfo else x.replace(tzinfo=UTC)


def seconds(text):
    return D((when(text) - EPOCH) // dt.timedelta(microseconds=1)) / 1000000


def days(text):
    return D((when(text) - EPOCH) // dt.timedelta(microseconds=1)) / 86400000000


def quote(x):
    return "'%s'" % x


# A probe: (form, SQL, $1 value or None, key). The key is what Python compares.
def text(x, key, form='text'):
    return (form, quote(x), x, key)


def number(x, key, form='number'):
    return (form, str(x), x, key)


NOT_A_VALUE = [text('abc', INVALID, 'not a value'), text('', INVALID, 'empty text')]
NO_VALUE = [('NULL', 'NULL', None, NULL)]

DATES = ['1899-12-31', '1969-12-31', '1970-01-01', '1970-01-10', '1999-12-31', '2024-02-29', '2025-05-31',
         '2025-06-01', '2025-06-02', '2025-10-01', '2026-01-01', '9999-12-31']
STAMPS = ['1899-12-31 23:59:59', '1969-12-31 23:59:59', '1970-01-01 00:00:00', '1970-01-01 00:00:09',
          '1970-01-01 00:00:10', '2001-09-09 01:46:39', '2001-09-09 01:46:40', '2025-05-31 23:59:59',
          '2025-06-01 00:00:00', '2025-06-01 00:00:01', '2025-10-01 12:00:00', '2026-01-01 00:00:00',
          '2286-11-20 17:46:40']
DECIMALS = ['-99999999999.99', '-100', '-9.5', '-3', '0', '0.01', '6.99', '7.00', '7.01', '9', '10', '10.5',
            '100', '99999999999.99']


def stamp_probes(unit):
    out = []
    for t in ['2025-06-01T00:00:00', '1969-12-31T23:59:59', '2001-09-09T01:46:40']:
        key = seconds(t) * unit
        out += [text(t.replace('T', ' '), key, 'text'), text(t + 'Z', key, 'text, Z'), number(int(key), key)]
    key = seconds('2025-06-01T00:00:00') * unit
    out += [text('2025-06-01T02:00:00+02:00', key, 'text, +02:00'), text('2025-06-01', key, 'only the date'),
            text(str(int(key)), key, 'number as text')]
    return out + NOT_A_VALUE + NO_VALUE


def decimal_probes():
    out = []
    for x in ['7.00', '10', '-3', '99999999999.99']:
        out += [text(x, D(x)), number(float(x) if '.' in x else int(x), D(x))]
    out += [text('7', D(7), 'text, 7 for 7.00'), number(7, D(7), 'number, 7 for 7.00'),
            text('7.005', D('7.005'), 'text, more digits'), number(100000000000000000000, D(10) ** 20, 'huge number')]
    return out + NOT_A_VALUE + NO_VALUE


def raw_number(v):
    if isinstance(v, dict) and '$int' in v:  # beyond what JSON numbers hold exactly
        return D(v['$int'])
    return D(repr(v)) if isinstance(v, float) else D(v)


def raw_decimal(v):
    return D(v['$decimal']) if isinstance(v, dict) else raw_number(v)


def raw_money(v):
    return D(v['minor_units']).scaleb(-v['scale'])


class Type:
    def __init__(self, name, sql, rows, probes, raw, control=False):
        self.name, self.sql, self.rows, self.probes, self.raw, self.control = name, sql, rows, probes, raw, control


def numbers(values):
    return [(str(v), D(v)) for v in values]


UUIDS = ['00000000-0000-0000-0000-000000000001', '11111111-1111-1111-1111-111111111111',
         '7fffffff-ffff-ffff-ffff-ffffffffffff', '80000000-0000-0000-0000-000000000000',
         'ffffffff-ffff-ffff-ffff-ffffffffffff', 'a0000000-0000-0000-0000-000000000000']
TEXTS = ['', '10', '7', '9', 'Zebra', 'a', 'ab', 'b', '2025-06-01', '2025-10-01']
BIGS = [-9223372036854775807, -9007199254740993, -100, -3, 0, 7, 10, 99, 100, 9007199254740992, 9007199254740993,
        9223372036854775807]


LABELS = ['new', 'paid', 'packed', 'sent', 'done', 'returned', 'lost', 'archived']  # not in alphabetical order


def raw_label(v):
    return D(LABELS.index(v)) if v in LABELS else D(str(v).replace('enum(', '').rstrip(')'))


def key_uuid(x):
    return x.replace('-', '').lower()


def key_time(x):
    h, m, s = (x.split(':') + ['0'])[:3]
    return D((int(h) * 3600 + int(m) * 60 + int(s)) * 1000)


TYPES = [
    Type('date', 'DATE', [(quote(x), days(x)) for x in DATES],
         [p for x in ['2025-06-01', '1969-12-31', '1970-01-10'] for p in (text(x, days(x)), number(int(days(x)), days(x)))]
         # Not a stored day, so the answer is the same whether the time counts or is cut off.
         + [text('2025-06-03 12:00:00', days('2025-06-03 12:00:00'), 'text with a time'),
            text('2025-13-45', INVALID, 'impossible date')] + NOT_A_VALUE + NO_VALUE, raw_number),
    Type('timestamp', 'TIMESTAMP', [(quote(x), seconds(x)) for x in STAMPS], stamp_probes(1), raw_number),
    Type('timestamptz', 'TIMESTAMPTZ', [(quote(x.replace(' ', 'T') + 'Z'), seconds(x) * 1000) for x in STAMPS]
         + [(quote('2025-06-01T00:00:00.500Z'), seconds('2025-06-01T00:00:00.500') * 1000)], stamp_probes(1000), raw_number),
    Type('timestamp_ms', 'TIMESTAMP_MS', [(quote(x.replace(' ', 'T') + 'Z'), seconds(x) * 1000) for x in STAMPS]
         + [(quote('2025-06-01T00:00:00.500Z'), seconds('2025-06-01T00:00:00.500') * 1000)], stamp_probes(1000), raw_number),
    Type('decimal', 'DECIMAL', [(quote(x), D(x)) for x in DECIMALS + ['7.0001', '0.0001']], decimal_probes(), raw_decimal),
    Type('numeric', 'NUMERIC(14,2)', [(quote(x), D(x)) for x in DECIMALS], decimal_probes(), raw_decimal),
    Type('money', 'MONEY', [(quote('USD ' + x), D(x)) for x in DECIMALS],
         [p for x in ['7.00', '10', '-3'] for p in (text('USD ' + x, D(x)), text(x + ' USD', D(x), 'text, amount first'))]
         + [text('USD 7', D(7), 'text, 7 for 7.00'), number(7, INVALID, 'number without currency')] + NOT_A_VALUE + NO_VALUE,
         raw_money),
    Type('int', 'INT', numbers([-100, -9, -3, 0, 6, 7, 8, 9, 10, 99, 100, 2147483647]),
         [p for x in [7, 10, -3] for p in (number(x, D(x)), text(str(x), D(x)))] + [number(7.5, D('7.5'), 'number, 7.5')]
         + NOT_A_VALUE + NO_VALUE, raw_number, True),
    Type('bigint', 'BIGINT', numbers(BIGS),
         [p for x in [7, 9007199254740993, -3] for p in (number(x, D(x)), text(str(x), D(x)))] + NOT_A_VALUE + NO_VALUE,
         raw_number, True),
    Type('float', 'FLOAT', numbers(['-100.5', '-9.5', '-3.0', '0.0', '0.25', '6.5', '7.0', '7.5', '10.0', '99.0', '100.0', '1e20']),
         [p for x in [7.5, 10.0, -3.0] for p in (number(x, D(repr(x))), text(repr(x), D(repr(x))))] + [number(7, D(7), 'number, 7 for 7.0')]
         + NOT_A_VALUE + NO_VALUE, raw_number, True),
    Type('time', 'TIME', [(quote(x), key_time(x)) for x in ['00:00:00', '00:00:09', '00:00:10', '09:00:00', '10:00:00', '10:00:01', '23:59:59']],
         [text('10:00:00', key_time('10:00:00')), text('10:00', key_time('10:00'), 'text, no seconds'), text('00:00:10', key_time('00:00:10')),
          number(36000000, INVALID)] + NOT_A_VALUE + NO_VALUE, raw_number, True),
    Type('uuid', 'UUID', [(quote(x), key_uuid(x)) for x in UUIDS],
         [text(UUIDS[1], key_uuid(UUIDS[1])), text(UUIDS[5].upper(), key_uuid(UUIDS[5]), 'text, upper case'),
          text(key_uuid(UUIDS[3]), key_uuid(UUIDS[3]), 'text, no dashes')] + NOT_A_VALUE + NO_VALUE, lambda v: key_uuid(v), True),
    Type('text', 'TEXT', [(quote(x), x) for x in TEXTS], [text('7', '7'), text('a', 'a'), text('2025-06-01', '2025-06-01')] + NO_VALUE, str, True),
    # The order is the order of the list. A number isn't checked: only SELECT returns one.
    Type('enum', 'ENUM(%s)' % ', '.join(map(quote, LABELS)), [(quote(x), D(i)) for i, x in enumerate(LABELS)],
         [text(x, D(LABELS.index(x))) for x in ('paid', 'archived', 'new')]
         + [text('gone', INVALID, 'not in the list'), text('PAID', D(LABELS.index('paid')), 'other case')] + NOT_A_VALUE + NO_VALUE, raw_label),
]
if ONLY:
    TYPES = [t for t in TYPES if t.name in ONLY]

# How the index and the rows come about.
INDEXES = {'BTREE': 'CREATE INDEX %(i)s ON %(t)s (c) USING BTREE', 'UNIQUE': 'CREATE UNIQUE INDEX %(i)s ON %(t)s (c)',
           'HASH': 'CREATE INDEX %(i)s ON %(t)s (c) USING HASH'}
SETUPS = ['none'] + ['%s %s' % (i, w) for i in INDEXES for w in ('before', 'after', 'middle')]
# Rows, restart, a few new rows, index, one more row.
LATE = ['%s restart' % i for i in INDEXES]


def table(t, setup, prefix='s'):
    return '%s_%s_%s' % (prefix, t.name, setup.replace(' ', '_').lower())


# ---------------------------------------------------------------- conditions
def conditions(probe, second):
    """(name, SQL, what Python expects of a key). `second` is another valid value."""
    _, sql, _, key = probe
    _, other, _, key2 = second
    known = key not in (INVALID, NULL)
    lt = lambda k: k < key
    out = [('<', 'c < {}', lt), ('<=', 'c <= {}', lambda k: k <= key), ('>', 'c > {}', lambda k: k > key),
           ('>=', 'c >= {}', lambda k: k >= key), ('=', 'c = {}', lambda k: k == key), ('<>', 'c <> {}', lambda k: k != key),
           ('NOT (<)', 'NOT (c < {})', lambda k: not k < key), ('NOT (=)', 'NOT (c = {})', lambda k: k != key),
           ('IN', 'c IN ({}, %s)' % other, lambda k: k in (key, key2)),
           ('NOT IN', 'c NOT IN ({}, %s)' % other, lambda k: k not in (key, key2)),
           ('OR', '(c = {} OR c = %s)' % other, lambda k: k in (key, key2)),
           ('AND', 'id > 0 AND c >= {}', lambda k: k >= key)]
    if known:
        low = key <= key2
        a, b = ('{}', other) if low else (other, '{}')
        out.append(('BETWEEN', 'c BETWEEN %s AND %s' % (a, b), lambda k: min(key, key2) <= k <= max(key, key2)))
        out.append(('NOT BETWEEN', 'NOT (c BETWEEN %s AND %s)' % (a, b), lambda k: not min(key, key2) <= k <= max(key, key2)))
    return out


def expected(rows, probe, name, match):
    """ids that must match, or None if nothing may match except by refusing."""
    key, second_only = probe[3], name in ('IN', 'OR')
    if key in (INVALID, NULL):
        return set()  # the caller allows the second value for IN and OR
    return {i for i, k in rows if k is not None and match(k)}


RESULTS = []


def record(t, storage, statement, setup, op, probe, how, sql, want, got, error, nulls, extra_ok=frozenset()):
    if error is not None:
        verdict = 'ok' if probe and probe[3] == INVALID else 'refused'
    elif got == want or (extra_ok and got == want | extra_ok):
        verdict = 'ok'
    elif (probe and probe[3] == NULL) or (got - want) | (want - got) <= nulls:
        verdict = 'null'
    elif probe and probe[3] in (INVALID, NULL):
        verdict = 'invalid'
    else:
        verdict = 'wrong'
    RESULTS.append(dict(type=t.name, control=t.control, storage=storage, statement=statement, setup=setup, op=op,
                        form=probe[0] if probe else '', value=probe[1] if probe else '', how=how, sql=sql, verdict=verdict,
                        missing=sorted(map(str, want - got))[:20] if got is not None else [],
                        extra=sorted(map(str, got - want))[:20] if got is not None else [], error=error))


def forms(probe):
    """As a literal and as $1."""
    yield 'literal', probe[1], None
    yield '$1', '$1', [probe[2]]


# ---------------------------------------------------------------- building the tables
def values_of(t, ids):
    rows = [(i + 1, sql, key) for i, (sql, key) in enumerate(t.rows)] + [(len(t.rows) + 1, 'NULL', None)]
    return [r for r in rows if ids is None or r[0] in ids]


def insert(s, name, rows):
    s.must('INSERT INTO %s (id, c, mark) VALUES %s' % (name, ', '.join('(%d, %s, 0)' % (i, sql) for i, sql, _ in rows)))


def build(s, t, setup, prefix='s', rows=None):
    name = table(t, setup, prefix)
    s.must('CREATE TABLE %s (id INTEGER, c %s, mark INTEGER)' % (name, t.sql))
    rows = rows or values_of(t, None)
    make = None
    if setup != 'none':
        kind, order = setup.split()
        make = INDEXES[kind] % dict(i='x_' + name, t=name)
        half = {'before': 0, 'after': len(rows), 'middle': len(rows) // 2}[order]
    else:
        half = len(rows)
    if rows[:half]:
        insert(s, name, rows[:half])
    if make:
        _, error = s.q(make)
        if error:
            print('  no index:', make, '->', error[:120], flush=True)
    if rows[half:]:
        insert(s, name, rows[half:])
    found = {int(r['id']) for r in s.must('SELECT id FROM %s' % name)}
    if found != {r[0] for r in rows}:
        raise SystemExit('%s: stored %r' % (name, found))
    return name


def begin_late(s, t, setup, prefix):
    name = table(t, setup, prefix)
    s.must('CREATE TABLE %s (id INTEGER, c %s, mark INTEGER)' % (name, t.sql))
    insert(s, name, values_of(t, None)[:-3])


def finish_late(s, t, setup, prefix):
    name, rows = table(t, setup, prefix), values_of(t, None)
    insert(s, name, rows[-3:-1])
    s.must(INDEXES[setup.split()[0]] % dict(i='x_' + name, t=name))
    insert(s, name, rows[-1:])


def pairs(t):
    return [(i, k) for i, _, k in values_of(t, None)]


def second_of(t, probe):
    valid = [p for p in t.probes if p[3] not in (INVALID, NULL)]
    number = probe[0].startswith('number') and probe[3] != INVALID
    for p in reversed(valid):
        if p[3] != probe[3] and p[0] == ('number' if number else valid[0][0]):
            return p
    return valid[-1]


def allowed(rows, probe, second, op):
    """With an invalid or missing value in IN and OR, the second value may still match."""
    if probe[3] in (INVALID, NULL) and op in ('IN', 'OR'):
        return {i for i, k in rows if k == second[3]}
    return frozenset()


def ids(rows):
    return {int(r['id']) for r in rows if r.get('id') is not None}


# ---------------------------------------------------------------- checks
def check_select(s, t, setup, storage):
    name, rows = table(t, setup), pairs(t)
    nulls = {i for i, k in rows if k is None}
    for probe in t.probes:
        second = second_of(t, probe)
        for op, cond, match in conditions(probe, second):
            want = expected(rows, probe, op, match)
            for how, sql, params in forms(probe):
                where = cond.format(sql)
                q = 'SELECT id FROM %s WHERE %s' % (name, where)
                got, error = s.q(q, params)
                record(t, storage, 'SELECT', setup, op, probe, how, q, want, ids(got) if got is not None else None, error,
                       nulls, allowed(rows, probe, second, op))
            if setup in ('none', 'BTREE after') and op in ('<', '=', 'BETWEEN'):
                q = 'SELECT COUNT(*) AS n FROM %s WHERE %s' % (name, cond.format(probe[1]))
                got, error = s.q(q)
                n = {'count %s' % list(got[0].values())[0]} if got else set()
                record(t, storage, 'COUNT', setup, op, probe, 'literal', q, {'count %d' % len(want)}, n if got is not None else None,
                       error, frozenset())


def check_order(s, t, setup, storage):
    name = table(t, setup)
    rows = [(i, k) for i, k in pairs(t) if k is not None]
    for direction in ('ASC', 'DESC'):
        want = [k for _, k in sorted(rows, key=lambda r: r[1], reverse=direction == 'DESC')]
        for limit in ('', ' LIMIT 3'):
            q = 'SELECT id, c FROM %s WHERE c IS NOT NULL ORDER BY c %s%s' % (name, direction, limit)
            got, error = s.q(q)
            keys = dict(rows)
            order = tuple(keys[int(r['id'])] for r in got) if got is not None else None
            wanted = tuple(want[:3] if limit else want)
            record(t, storage, 'ORDER BY', setup, direction + limit, None, '', q, {wanted}, {order} if got is not None else None, error, frozenset())
    for f, pick in (('MIN', min), ('MAX', max)):
        q = 'SELECT %s(c) AS n FROM %s' % (f, name)
        got, error = s.q(q)
        value = None
        if got:
            raw = list(got[0].values())[0]
            try:
                value = t.raw(raw) if raw is not None else None
            except (TypeError, ValueError, KeyError, decimal.InvalidOperation):
                value = 'unreadable %r' % (raw,)
        record(t, storage, f, setup, f, None, '', q, {pick(k for _, k in rows)}, {value} if got is not None else None, error, frozenset())
    q = 'SELECT c, COUNT(*) AS n FROM %s GROUP BY c' % name
    got, error = s.q(q)
    record(t, storage, 'GROUP BY', setup, 'groups', None, '', q, {'groups %d' % (len({k for _, k in rows}) + 1)},
           {'groups %d' % len(got)} if got is not None else None, error, frozenset())
    probe = t.probes[0]
    q = 'SELECT mark, COUNT(*) AS n FROM %s GROUP BY mark HAVING MAX(c) > %s' % (name, probe[1])
    got, error = s.q(q)
    want = {'groups %d' % (max(k for _, k in rows) > probe[3])}
    record(t, storage, 'HAVING', setup, 'MAX(c) >', probe, 'literal', q, want, {'groups %d' % len(got)} if got is not None else None, error, frozenset())


WRITE_OPS = {'<', '>=', '=', '<>', 'NOT (<)', 'IN', 'NOT IN', 'BETWEEN'}


def check_update(s, t, setup, storage, marks=itertools.count(1)):
    name, rows = table(t, setup, 'u'), pairs(t)
    nulls = {i for i, k in rows if k is None}
    for probe in t.probes:
        second = second_of(t, probe)
        for op, cond, match in conditions(probe, second):
            if op not in WRITE_OPS:
                continue
            for how, sql, params in forms(probe):
                mark = next(marks)
                q = 'UPDATE %s SET mark = %d WHERE %s' % (name, mark, cond.format(sql))
                _, error = s.q(q, params)
                got = ids(s.must('SELECT id FROM %s WHERE mark = %d' % (name, mark)))
                if error and got:
                    error = None  # it changed rows and reported an error
                record(t, storage, 'UPDATE', setup, op, probe, how, q, expected(rows, probe, op, match), got, error, nulls,
                       allowed(rows, probe, second, op))


def check_delete(s, t, setup, storage):
    name, rows = table(t, setup, 'd'), pairs(t)
    everything, nulls = {i for i, _ in rows}, {i for i, k in rows if k is None}
    for probe in t.probes:
        second = second_of(t, probe)
        for op, cond, match in conditions(probe, second):
            if op not in WRITE_OPS:
                continue
            for how, sql, params in forms(probe):
                q = 'DELETE FROM %s WHERE %s' % (name, cond.format(sql))
                _, error = s.q(q, params)
                left = ids(s.must('SELECT id FROM %s WHERE id > 0' % name))
                gone = everything - left
                if error and gone:
                    error = None
                record(t, storage, 'DELETE', setup, op, probe, how, q, expected(rows, probe, op, match), gone, error, nulls,
                       allowed(rows, probe, second, op))
                if gone:
                    insert(s, name, values_of(t, gone))


def check_first_delete(s, t, tables):
    """DELETE on rows that are only on disk: one table per condition."""
    rows = pairs(t)
    nulls = {i for i, k in rows if k is None}
    for name, (op, cond, match), probe, second in tables:
        q = 'DELETE FROM %s WHERE %s' % (name, cond.format(probe[1]))
        _, error = s.q(q)
        gone = {i for i, _ in rows} - ids(s.must('SELECT id FROM %s WHERE id > 0' % name))
        record(t, 'only on disk', 'DELETE', 'none', op, probe, 'literal', q, expected(rows, probe, op, match), gone,
               None if gone else error, nulls, allowed(rows, probe, second, op))


def first_delete_tables(t):
    out = []
    for n, probe in enumerate(t.probes[:4]):
        second = second_of(t, probe)
        for m, c in enumerate(conditions(probe, second)):
            if c[0] in ('<', '>=', '=', 'IN'):
                out.append(('f_%s_%d_%d' % (t.name, n, m), c, probe, second))
    return out


# ---- rows whose value changed after the index was made
def moving(t):
    """The rows to insert, the moves (id, SQL, key), and the rows after the moves."""
    rows = values_of(t, None)
    keep, spare = rows[:-3] + rows[-1:], rows[-3:-1]
    moves = [(keep[0][0],) + spare[0][1:], (keep[3][0],) + spare[1][1:]]
    new = {m[0]: m[2] for m in moves}
    return keep, moves, [(i, new.get(i, k)) for i, _, k in keep]


def move(s, name, moves):
    for i, sql, _ in moves:
        s.must('UPDATE %s SET c = %s WHERE id = %d' % (name, sql, i))


def moved_probes(t):
    keep, moves, _ = moving(t)
    old = [('old value', sql, None, k) for i, sql, k in keep if i in {m[0] for m in moves}]
    new = [('new value', sql, None, k) for _, sql, k in moves]
    return old + new + [p for p in t.probes if p[3] not in (INVALID, NULL)][:3]


MOVED_DELETES = ('<=', '=', 'IN', 'BETWEEN')


def check_moved(s, t, setup, storage, prefix):
    name, (_, _, rows) = table(t, setup, prefix), moving(t)
    nulls = {i for i, k in rows if k is None}
    for n, probe in enumerate(moved_probes(t)):
        second = second_of(t, probe)
        for m, (op, cond, match) in enumerate(conditions(probe, second)):
            want, where = expected(rows, probe, op, match), cond.format(probe[1])
            q = 'SELECT id FROM %s WHERE %s' % (name, where)
            got, error = s.q(q)
            record(t, storage, 'SELECT, moved rows', setup, op, probe, 'literal', q, want, ids(got) if got is not None else None, error, nulls)
            if op in ('<', '>=', 'BETWEEN'):
                q = 'SELECT COUNT(*) AS n FROM %s WHERE %s' % (name, where)
                got, error = s.q(q)
                record(t, storage, 'COUNT, moved rows', setup, op, probe, 'literal', q, {'count %d' % len(want)},
                       {'count %s' % list(got[0].values())[0]} if got else set() if got is not None else None, error, frozenset())
    # A write by the old value. One fresh table per condition, because it changes the rows.
    if storage == 'memory':
        old = moved_probes(t)[0]
        second = second_of(t, old)
        for statement, sql in (('DELETE, moved rows', 'DELETE FROM %s WHERE %s'), ('UPDATE, moved rows', 'UPDATE %s SET mark = 1 WHERE %s')):
            for op, cond, match in conditions(old, second):
                if op not in MOVED_DELETES:
                    continue
                keep, moves, rows = moving(t)
                fresh = build(s, t, setup, 'y', keep)
                move(s, fresh, moves)
                q = sql % (fresh, cond.format(old[1]))
                _, error = s.q(q)
                if statement.startswith('DELETE'):
                    got = {i for i, _ in rows} - ids(s.must('SELECT id FROM %s WHERE id > 0' % fresh))
                else:
                    got = ids(s.must('SELECT id FROM %s WHERE mark = 1' % fresh))
                record(t, storage, statement, setup, op, old, 'literal', q, expected(rows, old, op, match), got, None if got else error, nulls)
                s.must('DROP TABLE %s' % fresh)


def other_table(s, t):
    """Some of the same values, in another table, in another order."""
    name = 'o_%s' % t.name
    s.must('CREATE TABLE %s (oid INTEGER, c %s)' % (name, t.sql))
    chosen = [r for r in values_of(t, None) if r[2] is not None][::3]
    s.must('INSERT INTO %s (oid, c) VALUES %s' % (name, ', '.join('(%d, %s)' % (100 + i, sql) for i, sql, _ in reversed(chosen))))
    return name, [(100 + i, k) for i, _, k in chosen]


def check_joins(s, t, setup, storage):
    name, other = table(t, setup), 'o_%s' % t.name
    rows, chosen = pairs(t), [(100 + i, k) for i, _, k in [r for r in values_of(t, None) if r[2] is not None][::3]]
    want = {(i, o) for i, k in rows for o, k2 in chosen if k is not None and k == k2}
    q = 'SELECT a.id AS aid, b.oid AS boid FROM %s a JOIN %s b ON a.c = b.c' % (name, other)
    got, error = s.q(q)
    pair = lambda r: (int(r.get('aid', r.get('a.id'))), int(r.get('boid', r.get('b.oid'))))
    record(t, storage, 'JOIN', setup, 'ON =', None, '', q, want, {pair(r) for r in got} if got is not None else None, error, frozenset())
    for probe in t.probes:
        if probe[3] in (INVALID, NULL):
            continue
        for op, match in (('<', lambda k: k < probe[3]), ('=', lambda k: k == probe[3])):
            q = 'SELECT a.id AS aid, b.oid AS boid FROM %s a JOIN %s b ON a.id = b.oid WHERE a.c %s %s' % (name, other + '_same', op, probe[1])
            got, error = s.q(q)
            record(t, storage, 'JOIN', setup, 'WHERE ' + op, probe, 'literal', q, {(i, i) for i, k in rows if k is not None and match(k)},
                   {pair(r) for r in got} if got is not None else None, error, frozenset())
    q = 'SELECT id FROM %s WHERE c IN (SELECT c FROM %s)' % (name, other)
    got, error = s.q(q)
    record(t, storage, 'IN (SELECT)', setup, 'IN', None, '', q, {i for i, _ in want}, ids(got) if got is not None else None, error, frozenset())
    q = 'SELECT id FROM %s x WHERE EXISTS (SELECT 1 FROM %s y WHERE y.c = x.c)' % (name, other)
    got, error = s.q(q)
    record(t, storage, 'EXISTS', setup, '=', None, '', q, {i for i, _ in want}, ids(got) if got is not None else None, error, frozenset())


def check_merge(s, t, storage):
    name, other = 'm_%s' % t.name, 'o_%s' % t.name
    rows = pairs(t)
    chosen = {k for _, _, k in [r for r in values_of(t, None) if r[2] is not None][::3]}
    q = ('MERGE INTO %s USING %s ON %s.c = %s.c WHEN MATCHED THEN UPDATE SET mark = 5 '
         'WHEN NOT MATCHED THEN INSERT (id, c, mark) VALUES (%s.oid, %s.c, 6)' % (name, other, name, other, other, other))
    _, error = s.q(q)
    marked = {(int(r['id']), int(r['mark'])) for r in s.must('SELECT id, mark FROM %s WHERE mark > 0' % name)}
    record(t, storage, 'MERGE', 'none', 'ON =', None, '', q, {(i, 5) for i, k in rows if k in chosen and k is not None}, marked,
           None if marked else error, frozenset())


def check_conflict(s, t, storage):
    """The same value in another form is the same key. `WHERE` decides on the stored row."""
    rows = pairs(t)
    for setup in ('UNIQUE before', 'UNIQUE after'):
        name = table(t, setup, 'k')
        for n, probe in enumerate(t.probes):
            if probe[3] in (INVALID, NULL):
                continue
            hit = {i for i, k in rows if k == probe[3]}
            for how, sql, params in forms(probe):
                mark = 1000 + n * 2 + (how == '$1')
                q = 'INSERT INTO %s (id, c, mark) VALUES (%d, %s, 0) ON CONFLICT (c) DO UPDATE SET mark = %d' % (name, 900 + n, sql, mark)
                _, error = s.q(q, params)
                got = ids(s.must('SELECT id FROM %s WHERE mark = %d OR id >= 900' % (name, mark)))
                s.must('DELETE FROM %s WHERE id >= 900' % name)
                want = hit if hit else {900 + n}
                if error and got:
                    error = None
                record(t, storage, 'ON CONFLICT (c)', setup, '=', probe, how, q, want, got, error, frozenset())
    name = 'w_%s' % t.name
    for n, probe in enumerate(t.probes):
        for op, match in (('<', lambda k: k < probe[3]), ('>=', lambda k: k >= probe[3])):
            mark = 2000 + n * 2 + (op == '<')
            got, errors = set(), None
            for i, sql, k in values_of(t, None):
                q = 'INSERT INTO %s (id, c, mark) VALUES (%d, %s, 0) ON CONFLICT (id) DO UPDATE SET mark = %d WHERE %s.c %s %s' % (
                    name, i, sql, mark, name, op, probe[1])
                _, error = s.q(q)
                errors = errors or error
            got = ids(s.must('SELECT id FROM %s WHERE mark = %d' % (name, mark)))
            want = set() if probe[3] in (INVALID, NULL) else {i for i, k in rows if k is not None and match(k)}
            record(t, storage, 'ON CONFLICT WHERE', 'none', op, probe, 'literal', q, want, got, None if got else errors,
                   {i for i, k in rows if k is None})


def check_two_columns(s, t, storage):
    name = 'p_%s' % t.name
    rows = [r for r in values_of(t, None) if r[2] is not None]
    if storage == 'create':
        s.must('CREATE TABLE %s (id INTEGER, c %s, e %s)' % (name, t.sql, t.sql))
        s.must('INSERT INTO %s (id, c, e) VALUES %s' % (name, ', '.join('(%d, %s, %s)' % (a[0], a[1], b[1]) for a, b in zip(rows, reversed(rows)))))
        return
    keyed = [(a[0], a[2], b[2]) for a, b in zip(rows, reversed(rows))]
    for op, match in (('<', lambda a, b: a < b), ('>=', lambda a, b: a >= b), ('=', lambda a, b: a == b)):
        q = 'SELECT id FROM %s WHERE c %s e' % (name, op)
        got, error = s.q(q)
        record(t, storage, 'two columns', 'none', op, None, '', q, {i for i, a, b in keyed if match(a, b)}, ids(got) if got is not None else None, error, frozenset())


def big_value(t, i):
    if t.name == 'date':
        d = dt.date(1960, 1, 1) + dt.timedelta(days=i)
        return quote(d.isoformat()), days(d.isoformat())
    if t.name in ('timestamp', 'timestamptz', 'timestamp_ms'):
        x = (dt.datetime(1960, 1, 1) + dt.timedelta(hours=i * 40)).isoformat()
        return quote(x + 'Z'), seconds(x) * (1 if t.name == 'timestamp' else 1000)
    if t.name in ('decimal', 'numeric', 'money'):
        x = D(i - 5000) / 4
        return quote(('USD ' if t.name == 'money' else '') + '%.2f' % x), x
    if t.name in ('int', 'bigint'):
        return str(i - 5000), D(i - 5000)
    return None


BIG = 20000


def build_big(s, t):
    if big_value(t, 0) is None:
        return
    name = 'b_%s' % t.name
    s.must('CREATE TABLE %s (id INTEGER, c %s, mark INTEGER)' % (name, t.sql))
    for start in range(0, BIG, 400):
        s.must('INSERT INTO %s (id, c, mark) VALUES %s' % (name, ', '.join('(%d, %s, 0)' % (i, big_value(t, i)[0]) for i in range(start, start + 400))))


def check_big(s, t, storage):
    """Enough sorted rows for steps that skip blocks."""
    if big_value(t, 0) is None:
        return
    name, rows = 'b_%s' % t.name, [(i, big_value(t, i)[1]) for i in range(BIG)]
    for at in (4999, 5007, 15000):
        lit, key = big_value(t, at)
        lit2, key2 = big_value(t, at + 1500)
        probe = ('text' if lit.startswith("'") else 'number', lit, None, key)
        for op, cond, match in (('<', 'c < %s' % lit, lambda k: k < key), ('>=', 'c >= %s' % lit, lambda k: k >= key),
                                ('=', 'c = %s' % lit, lambda k: k == key),
                                ('BETWEEN', 'c BETWEEN %s AND %s' % (lit, lit2), lambda k: key <= k <= key2),
                                ('IN', 'c IN (%s, %s)' % (lit, lit2), lambda k: k in (key, key2)),
                                ('range', 'c >= %s AND c < %s' % (lit, lit2), lambda k: key <= k < key2)):
            want = {i for i, k in rows if match(k)}
            q = 'SELECT id FROM %s WHERE %s' % (name, cond)
            got, error = s.q(q)
            record(t, storage, 'SELECT, 20,000 rows', 'none', op, probe, 'literal', q, want, ids(got) if got is not None else None, error, frozenset())
    for d in ('ASC', 'DESC'):
        q = 'SELECT id FROM %s ORDER BY c %s LIMIT 5' % (name, d)
        got, error = s.q(q)
        want = tuple(range(5)) if d == 'ASC' else tuple(range(BIG - 1, BIG - 6, -1))
        record(t, storage, 'ORDER BY, 20,000 rows', 'none', d, None, '', q, {want}, {tuple(int(r['id']) for r in got)} if got is not None else None, error, frozenset())


def check_created_at(s, storage):
    """The system column. The numbers that RedDB returns are the truth here."""
    t = Type('created_at', '', [], [], raw_number)
    if storage == 'memory':
        s.must('CREATE TABLE sys_rows (id INTEGER, mark INTEGER)')
        for i in range(1, 7, 2):
            s.must('INSERT INTO sys_rows (id, mark) VALUES (%d, 0), (%d, 0)' % (i, i + 1))
            time.sleep(1.2)
    rows = [(int(r['id']), int(r['created_at'])) for r in s.must('SELECT id, created_at FROM sys_rows')]
    unit = 1000 if rows[0][1] > 10 ** 12 else 1
    at = sorted({k for _, k in rows})[1]
    iso = lambda k: dt.datetime.fromtimestamp(k / unit, UTC).isoformat(timespec='milliseconds' if unit == 1000 else 'seconds').replace('+00:00', 'Z')
    probes = [number(k, k) for k in (at, at - 86400 * unit, at + 86400 * unit)] + [text(iso(k), k) for k in (at, at - 86400 * unit, at + 86400 * unit)]
    year = lambda y: int((dt.datetime(y, 1, 1, tzinfo=UTC) - EPOCH).total_seconds()) * unit
    probes += [text('2020-01-01', year(2020), 'only the date'), text('2099-01-01', year(2099), 'only the date')] + NOT_A_VALUE
    second = number(at, at)
    for probe in probes:
        for op, cond, match in conditions(probe, second):
            cond = (' ' + cond).replace(' c ', ' created_at ').replace('(c ', '(created_at ').strip()
            want = expected(rows, probe, op, match)
            for how, sql, params in forms(probe):
                q = 'SELECT id FROM sys_rows WHERE %s' % cond.format(sql)
                got, error = s.q(q, params)
                record(t, storage, 'SELECT', 'none', op, probe, how, q, want, ids(got) if got is not None else None, error, frozenset(), allowed(rows, probe, second, op))
            if op in ('<', '>='):
                mark = len(RESULTS) + 1
                q = 'UPDATE sys_rows SET mark = %d WHERE %s' % (mark, cond.format(probe[1]))
                _, error = s.q(q)
                got = ids(s.must('SELECT id FROM sys_rows WHERE mark = %d' % mark))
                record(t, storage, 'UPDATE', 'none', op, probe, 'literal', q, want, got, None if got else error, frozenset())


# ---------------------------------------------------------------- run
def split_index():
    """Wrong with an index, right for the same condition without one."""
    key = lambda r: (r['type'], r['storage'], r['statement'], r['op'], r['form'], r['how'], r['value'])
    plain = {key(r): r['verdict'] for r in RESULTS if r['setup'] == 'none'}
    for r in RESULTS:
        if r['verdict'] in ('wrong', 'invalid', 'null') and r['setup'] != 'none' and plain.get(key(r)) == 'ok':
            r['verdict'] = 'index'


VERDICTS = ('ok', 'wrong', 'invalid', 'refused', 'null', 'index')


def report(took, count):
    split_index()
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, 'results.jsonl'), 'w', encoding='utf-8') as f:
        for r in RESULTS:
            if r['verdict'] != 'ok':
                f.write(json.dumps(r) + '\n')
    lines = ['%d checks, %d statements, %d s' % (len(RESULTS), count, took), '']
    total = collections.Counter((r['type'], r['verdict']) for r in RESULTS)
    order = [t.name for t in TYPES] + ['created_at']
    lines.append(('%-14s' + ' %8s' * len(VERDICTS)) % (('type',) + VERDICTS))
    for n in order:
        lines.append(('%-14s' + ' %8d' * len(VERDICTS)) % ((n,) + tuple(total[n, v] for v in VERDICTS)))
    for verdict in ('wrong', 'invalid', 'refused', 'index'):
        lines += ['', '== %s: type | statement | operators | forms | index | where' % verdict]
        groups = collections.OrderedDict()
        for r in RESULTS:
            if r['verdict'] == verdict:
                groups.setdefault((r['type'], r['statement']), []).append(r)
        for (n, st), rs in groups.items():
            uniq = lambda k: ', '.join(sorted({r[k] for r in rs if r[k]}))
            lines.append('%s | %s | %d | %s | %s | %s | %s' % (n, st, len(rs), uniq('op'), uniq('form'), uniq('setup'), uniq('storage')))
            e = rs[0]
            lines.append('      e.g. %s -> %s' % (e['sql'], e['error'] or 'missing %s extra %s' % (e['missing'][:8], e['extra'][:8])))
    with open(os.path.join(OUT, 'summary.txt'), 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')
    print('\n'.join(lines[:3 + len(order)]))
    return verdict_table(order)


def verdict_table(order):
    """FAIL: wrong rows, an invalid value that matched, or wrong only with an index."""
    cell = collections.Counter((r['type'], r['setup'], r['verdict'] in ('wrong', 'invalid', 'index')) for r in RESULTS)
    lines, failed = [], False
    for n in order:
        if not any(cell[n, x, b] for x in SETUPS + LATE for b in (True, False)):
            continue
        lines.append(n)
        for x in SETUPS + LATE:
            bad, good = cell[n, x, True], cell[n, x, False]
            if bad or good:
                failed |= bad > 0
                lines.append('    %-5s %-14s %s' % ('FAIL' if bad else 'PASS', 'no index' if x == 'none' else x,
                                                   '%d of %d checks wrong' % (bad, bad + good) if bad else '%d checks' % good))
    by = collections.Counter(r['verdict'] for r in RESULTS)
    lines += ['', 'Not counted as FAIL: %d compared with NULL or NULL rows (B-382, B-383), %d refused with an error for a valid value.'
              % (by['null'], by['refused']), 'RESULT: %s' % ('FAIL' if failed else 'PASS')]
    text = '\n'.join(lines)
    print('\n' + text)
    with open(os.path.join(OUT, 'pass-fail.txt'), 'w', encoding='utf-8') as f:
        f.write(text + '\n')
    return failed


def make_tables(s, t):
    check_two_columns(s, t, 'create')
    for setup in SETUPS:
        for prefix in 'sud':
            build(s, t, setup, prefix)
        keep, moves, _ = moving(t)
        move(s, build(s, t, setup, 'v', keep), moves)
        build(s, t, setup, 'z', keep)
    for setup in LATE:
        for prefix in 'sud':
            begin_late(s, t, setup, prefix)
    for setup in ('UNIQUE before', 'UNIQUE after'):
        build(s, t, setup, 'k')
    for name, id_type in (('w', 'INTEGER UNIQUE'), ('m', 'INTEGER')):
        s.must('CREATE TABLE %s_%s (id %s, c %s, mark INTEGER)' % (name, t.name, id_type, t.sql))
        insert(s, '%s_%s' % (name, t.name), values_of(t, None))
    other_table(s, t)
    s.must('CREATE TABLE o_%s_same (oid INTEGER)' % t.name)
    s.must('INSERT INTO o_%s_same (oid) VALUES %s' % (t.name, ', '.join('(%d)' % i for i, _ in pairs(t))))
    for name, _, _, _ in first_delete_tables(t):
        s.must('CREATE TABLE %s (id INTEGER, c %s, mark INTEGER)' % (name, t.sql))
        insert(s, name, values_of(t, None))
    build_big(s, t)


def check_reads(s, t, storage):
    for setup in SETUPS:
        check_select(s, t, setup, storage)
        check_order(s, t, setup, storage)
        check_moved(s, t, setup, storage, 'v')
        if storage == 'only on disk':
            move(s, table(t, setup, 'z'), moving(t)[1])
            check_moved(s, t, setup, 'moved after a restart', 'z')
        if setup in ('none', 'BTREE after', 'HASH before'):
            check_joins(s, t, setup, storage)
    check_two_columns(s, t, storage)
    check_big(s, t, storage)


def check_type(s, t):
    if OLD_EXE:
        s.exe = os.path.abspath(OLD_EXE)
        s.stop()
        s.start()
        make_tables(s, t)
        s.restart_with(EXE, OLD_STOP == 'checkpoint')
    else:
        make_tables(s, t)
        check_reads(s, t, 'memory')
        for setup in SETUPS:
            check_update(s, t, setup, 'memory')
            check_delete(s, t, setup, 'memory')
        s.restart_from_disk()
    check_reads(s, t, 'only on disk')
    for setup in LATE:
        for prefix in 'sud':
            finish_late(s, t, setup, prefix)
        check_select(s, t, setup, 'only on disk')
        check_order(s, t, setup, 'only on disk')
        check_update(s, t, setup, 'after a restart')
        check_delete(s, t, setup, 'after a restart')
    check_first_delete(s, t, first_delete_tables(t))
    check_merge(s, t, 'only on disk')
    for setup in SETUPS:
        check_update(s, t, setup, 'after a restart')
        check_delete(s, t, setup, 'after a restart')
    check_conflict(s, t, 'after a restart')


def main():
    began, count = time.time(), 0
    system = (not ONLY or 'created_at' in ONLY) and not OLD_EXE
    crashed = []
    for t in TYPES + ([None] if system else []):
        folder = tempfile.mkdtemp(prefix='b402-')
        s = Server(folder)
        s.start()
        try:
            if t:
                check_type(s, t)
            else:
                check_created_at(s, 'memory')
                s.restart_from_disk()
                check_created_at(s, 'only on disk')
        except (Exception, SystemExit) as problem:  # the other types still run
            crashed.append('%s: %r' % (t.name if t else 'created_at', problem))
            print('STOPPED', crashed[-1], flush=True)
        finally:
            s.stop()
            shutil.rmtree(folder, ignore_errors=True)
        count += s.count
        print('%s done at %d s' % (t.name if t else 'created_at', time.time() - began), flush=True)
    failed = report(time.time() - began, count)
    print('Details: %s' % os.path.join(OUT, 'summary.txt'))
    if crashed:
        print('RESULT: FAIL, not complete: %s' % '; '.join(crashed))
    return 1 if failed or crashed else 0


if __name__ == '__main__':
    sys.exit(main())
