# usage: python wire_params.py <red executable> [output folder]
# B-402: the same conditions with $1 over RedWire (query with parameters, prepared statement)
# and over the Postgres protocol. The value is sent as text and in its own type.
# Expected rows come from compare_types.py. DELETE is checked through HTTP.
import asyncio, os, shutil, socket, struct, sys, tempfile, types
HERE = os.path.dirname(os.path.abspath(__file__))
exe, out = os.path.abspath(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else os.path.join(tempfile.gettempdir(), 'b402-wire')
sys.argv = ['compare_types.py', exe, out]
HTTP, WIRE, PG = 18640, 18641, 18642
os.environ['B402_PORT'] = str(HTTP)
sys.path[:0] = [HERE, os.path.join(HERE, 'pydrv')]
sys.modules['httpx'] = types.SimpleNamespace(AsyncClient=object, HTTPError=Exception)
import compare_types as C
from reddb_asyncio.redwire import Frame, RedwireClient, RedwireOptions, encode_query_with_params, normalize_json_value, _json_loads
import datetime as dt, re, subprocess
real = subprocess.Popen
C.subprocess.Popen = lambda args, **k: real(args + ['--wire-bind', '127.0.0.1:%d' % WIRE, '--pg-bind', '127.0.0.1:%d' % PG], **k)
INVALID, NULL = C.INVALID, C.NULL


# ---------------------------------------------------------------- Postgres, only what this needs
class Postgres:
    def __init__(self):
        self.s = socket.create_connection(('127.0.0.1', PG), timeout=60)
        body = struct.pack('>I', 196608) + b'user\0test\0database\0test\0\0'
        self.s.sendall(struct.pack('>I', len(body) + 4) + body)
        self.until_ready()

    def read(self, n):
        b = b''
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x:
                raise SystemExit('Postgres: the server closed the connection')
            b += x
        return b

    def until_ready(self):
        rows, error = [], None
        while True:
            kind, size = struct.unpack('>cI', self.read(5))
            body = self.read(size - 4)
            if kind == b'R' and struct.unpack('>I', body[:4])[0]:
                raise SystemExit('Postgres: it wants a login')
            if kind == b'D':
                n = struct.unpack_from('>i', body, 2)[0]
                rows.append(body[6:6 + n].decode())
            if kind == b'E':
                error = ' '.join(x[1:].decode('utf-8', 'replace') for x in body.split(b'\0') if x[:1] == b'M')
            if kind == b'Z':
                return rows, error

    def query(self, sql, values):
        """values: [(oid, format, bytes or None)]"""
        msg = lambda k, b: k + struct.pack('>I', len(b) + 4) + b
        parse = b'\0' + sql.encode() + b'\0' + struct.pack('>H', len(values)) + b''.join(struct.pack('>I', o) for o, _, _ in values)
        bind = b'\0\0' + struct.pack('>H', len(values)) + b''.join(struct.pack('>H', f) for _, f, _ in values) + struct.pack('>H', len(values))
        for _, _, v in values:
            bind += struct.pack('>i', -1) if v is None else struct.pack('>i', len(v)) + v
        self.s.sendall(msg(b'P', parse) + msg(b'B', bind + struct.pack('>H', 0)) + msg(b'E', b'\0' + struct.pack('>I', 0)) + msg(b'S', b''))
        return self.until_ready()


# ---------------------------------------------------------------- one value in its own type
OIDS = {'date': 1082, 'timestamp': 1114, 'timestamptz': 1184, 'timestamp_ms': 1184, 'decimal': 1700, 'numeric': 1700, 'int': 23, 'bigint': 20,
        'float': 701, 'time': 1083, 'uuid': 2950, 'text': 25, 'money': 0, 'enum': 0}


def moment_seconds(t, key):
    return int(key * 86400 if t.name == 'date' else key if t.name == 'timestamp' else key / 1000)


def pg_text(t, text, key):
    return (OIDS[t.name], 0, text.encode())


def pg_binary(t, text, key):
    n, k = t.name, key
    if n == 'date': return (1082, 1, struct.pack('>i', int(k) - 10957))
    if n in ('timestamp', 'timestamptz', 'timestamp_ms'): return (OIDS[n], 1, struct.pack('>q', (moment_seconds(t, k) - 946684800) * 1000000))
    if n == 'int': return (23, 1, struct.pack('>i', int(k)))
    if n == 'bigint': return (20, 1, struct.pack('>q', int(k)))
    if n == 'float': return (701, 1, struct.pack('>d', float(k)))
    if n == 'time': return (1083, 1, struct.pack('>q', int(k) * 1000))
    if n == 'uuid': return (2950, 1, bytes.fromhex(k))
    if n == 'text': return (25, 1, text.encode())
    return None


def redwire_native(t, text, key):
    n = t.name
    if n in ('date', 'timestamp', 'timestamptz', 'timestamp_ms'): return {'$ts': moment_seconds(t, key)}
    if n in ('int', 'bigint'): return int(key)
    if n in ('float', 'decimal', 'numeric'): return float(key)
    if n == 'uuid': return {'$uuid': text}
    return None


def prepared_native(t, text, key):
    n = t.name
    if n in ('int', 'bigint', 'date', 'timestamp', 'timestamptz', 'timestamp_ms'): return int(key)
    if n in ('float', 'decimal', 'numeric'): return float(key)
    return None


def wire_value(v):
    if v is None: return b'\x00'
    if isinstance(v, int): return VAL['I64'] + struct.pack('<q', v)
    if isinstance(v, float): return VAL['F64'] + struct.pack('<d', v)
    b = v.encode(); return VAL['TEXT'] + struct.pack('<I', len(b)) + b


VAL = {'I64': b'\x01', 'F64': b'\x02', 'TEXT': b'\x03'}
LITERAL = re.compile(r"'(?:[^']|'')*'|(?<![\w.'])-?\d+(?:\.\d+)?(?![\w.'])")
WAYS = ('RedWire, text', 'RedWire, own type', 'prepared, text', 'prepared, own type', 'Postgres, no type', 'Postgres, typed text', 'Postgres, typed binary')


class Clients:
    async def open(self):
        self.db = await RedwireClient.connect(RedwireOptions('127.0.0.1', WIRE))
        self.pg, self.n = Postgres(), 0

    async def trip(self, kind, payload):
        r = await self.db._round_trip(Frame(kind=kind, correlation_id=self.db._corr(), payload=payload))
        return (None, r.payload.decode('utf-8', 'replace')) if r.kind == 0x03 else (r, None)

    def ids_binary(self, b):
        n, pos = struct.unpack_from('<H', b, 0)[0], 2
        for _ in range(n):
            pos += 2 + struct.unpack_from('<H', b, pos)[0]
        rows, pos = struct.unpack_from('<I', b, pos)[0], pos + 4
        if not rows: return set()
        size = (len(b) - pos) // rows
        return {struct.unpack_from('<q', b, pos + i * size + 1)[0] for i in range(rows)}

    async def run(self, way, t, sql, cond, text, key):
        """`cond` has {} for the value. None: this way has no such value. Otherwise (ids or None, error)."""
        missing = key == NULL
        if key == INVALID and ('own type' in way or 'typed' in way): return None
        if way.startswith('RedWire'):
            value = None if missing else text if way.endswith('text') else redwire_native(t, text, key)
            if value is None and not missing: return None
            r, e = await self.trip(0x28, encode_query_with_params(sql + cond.format('$1'), [value]))
            if e: return None, e
            data = normalize_json_value(_json_loads(r.payload))
            recs = (data.get('result') or data).get('records') or data.get('rows') or []
            return {int((x.get('values') or x)['id']) for x in recs if (x.get('values') or x).get('id') is not None}, None
        if way.startswith('prepared'):
            value = None if missing else text if way.endswith('text') else prepared_native(t, text, key)
            if value is None: return None  # the server counts literals, NULL is none
            self.n += 1
            full = sql + cond.format("'@@'")
            lits = [x.group() for x in LITERAL.finditer(full)]
            if any(x.startswith('-') for x in lits): return None
            r, e = await self.trip(0x0D, struct.pack('<I', self.n) + struct.pack('<I', len(full.encode())) + full.encode())
            if e: return None, 'PREPARE: ' + e
            count = struct.unpack_from('<H', r.payload, 4)[0]
            if count != len(lits): return None, 'PREPARE: %d parameters instead of %d' % (count, len(lits))
            values = [value if x == "'@@'" else x[1:-1] if x[0] == "'" else float(x) if '.' in x else int(x) for x in lits]
            r, e = await self.trip(0x0F, struct.pack('<IH', self.n, count) + b''.join(map(wire_value, values)))
            if e: return None, e
            return self.ids_binary(r.payload) if sql.startswith('SELECT') else set(), None
        value = (OIDS[t.name], 0, None) if missing else (0, 0, text.encode()) if way.endswith('no type') else pg_text(t, text, key) if way.endswith('text') else pg_binary(t, text, key)
        if value is None: return None
        rows, e = self.pg.query(sql + cond.format('$1'), [value])
        return (None, e) if e else ({int(x) for x in rows} if sql.startswith('SELECT') else set(), None)


READS = ('<', '<=', '>=', '=', '<>', 'NOT (<)', 'IN', 'NOT IN', 'OR', 'BETWEEN')
WRITES = ('<', '=', '<>', 'IN', 'NOT IN')


def probes_of(t):
    """Three values as text with their key, one that is no value, and NULL."""
    seen, out = set(), []
    for form, sql, value, key in t.probes:
        if key in (INVALID, NULL) or key in seen or not isinstance(value, str): continue
        if t.name == 'date' and len(value) > 10: continue
        seen.add(key); out.append((form, sql, value, key))
        if len(out) == 3: break
    return out + ([('not a value', "'abc'", 'abc', INVALID)] if t.name != 'text' else []) + [('NULL', 'NULL', None, NULL)]


async def main():
    folder = tempfile.mkdtemp(prefix='b402w-')
    s = C.Server(folder); s.start()
    c = Clients(); await c.open()
    try:
        for t in C.TYPES:
            rows, probes = C.pairs(t), probes_of(t)
            nulls = {i for i, k in rows if k is None}
            every = {i for i, _ in rows}
            for setup in ('none', 'BTREE after', 'HASH after'):
                read, write = C.build(s, t, setup, 's'), C.build(s, t, setup, 'd')
                for probe in probes:
                    second = next(p for p in reversed(probes) if p[3] not in (INVALID, NULL, probe[3]))
                    for op, cond, match in C.conditions(probe, second):
                        want, also = C.expected(rows, probe, op, match), C.allowed(rows, probe, second, op)
                        for way in WAYS:
                            if op in READS:
                                got = await c.run(way, t, 'SELECT id FROM %s WHERE ' % read, cond, probe[2], probe[3])
                                if got:
                                    C.record(t, way, 'SELECT', setup, op, probe, '$1', cond.format('$1'), want, got[0], got[1], nulls, also)
                            if op in WRITES:
                                got = await c.run(way, t, 'DELETE FROM %s WHERE ' % write, cond, probe[2], probe[3])
                                if got:
                                    gone = every - C.ids(s.must('SELECT id FROM %s WHERE id > 0' % write))
                                    C.record(t, way, 'DELETE', setup, op, probe, '$1', cond.format('$1'), want, gone, None if gone else got[1], nulls, also)
                                    if gone: C.insert(s, write, C.values_of(t, gone))
            print('%s done' % t.name, flush=True)
    finally:
        s.stop(); shutil.rmtree(folder, ignore_errors=True)
    table = {}
    for r in C.RESULTS:
        table.setdefault((r['type'], r['storage']), {}).setdefault(r['verdict'], []).append(r)
    for (n, way), v in table.items():
        e = (v.get('wrong') or v.get('invalid') or v.get('refused') or [None])[0]
        print('%-13s %-24s %s %s' % (n, way, '  '.join('%s %d' % (k, len(x)) for k, x in sorted(v.items())), '| e.g. %s %s %s, %s: %s' % (e['statement'], e['sql'], e['value'], e['setup'], e['error'] or 'missing %s extra %s' % (e['missing'][:5], e['extra'][:5])) if e else ''))
    os.makedirs(out, exist_ok=True)
    import json
    with open(os.path.join(out, 'results.jsonl'), 'w', encoding='utf-8') as f:
        for r in C.RESULTS:
            if r['verdict'] != 'ok': f.write(json.dumps(r) + '\n')
    bad = sum(r['verdict'] in ('wrong', 'invalid') for r in C.RESULTS)
    print('RESULT: %s, %d checks, %d wrong' % ('FAIL' if bad else 'PASS', len(C.RESULTS), bad))
    return 1 if bad else 0


sys.exit(asyncio.run(main()))
