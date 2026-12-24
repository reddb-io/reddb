"""B-543 on one server: are the rows of expired and dropped chunks deleted, and never another row?
python -I expiry.py <red> [older red]     made-up data, loopback, no login. Exit 1 on any FAIL.

A  TTL of a new table        B  kills in the middle of a deletion     C  dropped chunks, late rows, a kill right after
D  an open transaction       E  a folder of the older version, before and after SET_TTL, and going back
F  dump and restore          G  a sweep in the future, a TTL of 0 and unknown durations delete nothing
"""
import json, os, pathlib, shutil, socket, struct, subprocess, sys, tempfile, time, urllib.request, urllib.error
BIN = sys.argv[1]; OLD = sys.argv[2] if len(sys.argv) > 2 else None
HOUR = 3600 * 10**9; top = pathlib.Path(tempfile.mkdtemp(prefix='exp-', dir=os.environ.get('TMPDIR'))); bad = []
now_hour = lambda: time.time_ns() // HOUR * HOUR

def port():
    s = socket.socket(); s.bind(('127.0.0.1', 0)); p = s.getsockname()[1]; s.close(); return p
def clean(): return {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}

class Server:
    all = []
    def __init__(self, name, binary=None): self.dir = top / name; self.dir.mkdir(exist_ok=True); self.db = self.dir / 'd.rdb'; Server.all.append(self); self.start(binary or BIN)
    def start(self, binary=None):
        self.bin = binary or self.bin; self.h, self.p = port(), port(); self.log = open(self.dir / 'server.log', 'a')
        self.proc = subprocess.Popen([self.bin, 'server', '--path', str(self.db), '--http', '--http-bind', f'127.0.0.1:{self.h}', '--pg-bind', f'127.0.0.1:{self.p}'], env=clean(), stdout=self.log, stderr=self.log)
        for _ in range(600):
            time.sleep(.1)
            try: urllib.request.urlopen(f'http://127.0.0.1:{self.h}/health', timeout=2); return
            except urllib.error.HTTPError: return
            except Exception: assert self.proc.poll() is None, (self.dir / 'server.log').read_text(errors='replace')[-800:]
        raise SystemExit('the server did not start')
    def kill(self): self.proc.kill(); self.proc.wait(60); self.log.close()
    def stop(self):
        # On Windows this is a kill, so a checkpoint comes first.
        self.post('/checkpoint'); self.proc.terminate(); self.proc.wait(120); self.log.close()
    def post(self, path, body=b''):
        try: return urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{self.h}{path}', body, {'content-type': 'application/json'}), timeout=120).read()
        except urllib.error.HTTPError as e: return e.read()
    def q(self, sql):
        try: return json.loads(self.post('/query', json.dumps({'query': sql}).encode()))
        except Exception as e: return {'error': 'no answer: ' + str(e)[:100]}
    def must(self, sql): r = self.q(sql); assert r.get('ok'), (sql[:200], r); return r
    def rows(self, sql): return [x['values'] for x in self.must(sql)['result']['records']]
    def one(self, sql): return next(iter(self.rows(sql)[0].values()))
    def add(self, table, hour_ns, first, count, step=10**9):
        for i in range(0, count, 1000): self.must(f'INSERT INTO {table} (ts, v) VALUES ' + ','.join(f'({hour_ns + k * step}, {first + k})' for k in range(i, min(i + 1000, count))))
    def ids(self, table): return sorted(int(r['v']) for r in self.rows(f'SELECT v FROM {table} LIMIT 1000000'))
    def chunks(self, table): v = self.one(f"SELECT HYPERTABLE_SHOW_CHUNKS('{table}') AS c"); return v if isinstance(v, list) else json.loads(v or '[]')

class Pg:
    """Just enough of the Postgres protocol for simple queries on one connection."""
    def __init__(self, p):
        self.s = socket.create_connection(('127.0.0.1', p), 60); body = struct.pack('!I', 196608) + b'user\0reddb\0database\0reddb\0\0'
        self.s.sendall(struct.pack('!I', len(body) + 4) + body); self.answer()
    def exact(self, n):
        out = b''
        while len(out) < n: part = self.s.recv(n - len(out)); assert part, 'connection closed'; out += part
        return out
    def answer(self):
        rows, error = [], None
        while True:
            kind = self.exact(1); body = self.exact(struct.unpack('!I', self.exact(4))[0] - 4)
            if kind == b'D':
                n, at, row = struct.unpack('!H', body[:2])[0], 2, []
                for _ in range(n):
                    size = struct.unpack('!i', body[at:at + 4])[0]; at += 4; row.append(None if size < 0 else body[at:at + size].decode()); at += max(size, 0)
                rows.append(row)
            if kind == b'E': error = body.decode(errors='replace')
            if kind == b'Z': return rows, error
    def q(self, sql): self.s.sendall(b'Q' + struct.pack('!I', len(sql.encode()) + 5) + sql.encode() + b'\0'); rows, error = self.answer(); assert not error, (sql[:100], error); return rows

def check(name, good, detail=''):
    print(f"{'PASS' if good else 'FAIL'} {name}{'' if good and not detail else ': ' + str(detail)[:400]}", flush=True)
    if not good: bad.append(name)
def until(cond, seconds=90):
    end = time.time() + seconds
    while time.time() < end:
        if cond(): return True
        time.sleep(.3)
    return cond()
def agree(s, table, want, what):
    """Every way to read must give the same rows, and the list must not name an empty chunk."""
    got = s.ids(table); check(f'{what}: exactly the right rows', got == sorted(want), f'{len(got)} rows, expected {len(want)}, missing {sorted(set(want) - set(got))[:5]}, too many {sorted(set(got) - set(want))[:5]}')
    count = s.one(f'SELECT COUNT(*) AS c FROM {table}'); far = s.ids(f'{table} WHERE ts >= 1'); ranged = s.one(f'SELECT COUNT(*) AS c FROM {table} WHERE ts >= 1')
    check(f'{what}: count, range and index agree', count == len(got) == len(far) == ranged, (count, len(got), len(far), ranged))
def table(s, name, ttl="TTL '2h'"): s.must(f"CREATE HYPERTABLE {name} TIME_COLUMN ts CHUNK_INTERVAL '1h' {ttl}")

def a_ttl():
    s = Server('a'); base = now_hour(); table(s, 't')
    s.add('t', base - 9 * HOUR, 0, 3000); s.post('/checkpoint'); s.add('t', base - 8 * HOUR, 3000, 500); s.add('t', base, 10000, 200)
    # One chunk with an expired row and one that is not: it stays whole.
    s.must(f'INSERT INTO t (ts, v) VALUES ({base - 3 * HOUR + 1}, 20000)'); edge = time.time_ns() - 2 * HOUR
    s.must(f'INSERT INTO t (ts, v) VALUES ({edge + 600 * 10**9}, 20001)')
    keep = list(range(10000, 10200)) + [20001] + ([20000] if (edge + 600 * 10**9) // HOUR == (base - 3 * HOUR + 1) // HOUR else [])
    s.must('CREATE INDEX t_ts ON t (ts)')
    check('A expired rows go', until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == len(keep)), s.one('SELECT COUNT(*) AS c FROM t')); agree(s, 't', keep, 'A')
    check('A empty chunks leave the list', until(lambda: len(s.chunks('t')) == len({(edge + 600 * 10**9) // HOUR, base // HOUR})), s.chunks('t'))
    s.add('t', base - 9 * HOUR, 30000, 10); check('A a late expired row goes too', until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == len(keep))); agree(s, 't', keep, 'A late rows')
    s.stop(); s.start(); time.sleep(3); agree(s, 't', keep, 'A after a restart'); s.kill()

def watch(s, seen=[]):
    c = s.one('SELECT COUNT(*) AS c FROM t')
    if not seen or seen[-1][1] != c: seen.append((round(time.time(), 1), c)); print('     rows left', c, 'after', round(seen[-1][0] - seen[0][0], 1), 's', flush=True)
    return c
def b_kills(n=60000, kills=6):
    s = Server('b'); base = now_hour(); table(s, 't', ''); s.must('CREATE INDEX t_v ON t (v)')
    for h in range(3): s.add('t', base - (9 - h) * HOUR, h * n // 3, n // 3, 10**8)
    s.add('t', base, 10**6, 500); keep = range(10**6, 10**6 + 500); s.post('/checkpoint'); s.must("SELECT HYPERTABLE_SET_TTL('t', '2h') AS r"); seen = []
    for k in range(kills):
        left = s.one('SELECT COUNT(*) AS c FROM t'); time.sleep(.4 + .3 * k); s.kill(); s.start(); now = s.one('SELECT COUNT(*) AS c FROM t'); seen.append(now)
        ids = s.ids('t'); check(f'B kill {k + 1}: {now} rows left, all kept rows there, no row twice', set(keep) <= set(ids) and len(set(ids)) == len(ids) <= now <= left, (len(ids), now, left))
    print('     rows after each kill', seen, '' if any(500 < x < n for x in seen) else '- NO KILL HIT THE MIDDLE, does not count')
    check('B the deletion ends after the kills', until(lambda: watch(s) == 500, 1200), s.one('SELECT COUNT(*) AS c FROM t')); agree(s, 't', list(keep), 'B')
    check('B the index has no deleted row', s.one('SELECT COUNT(*) AS c FROM t WHERE v < 1000000') == 0); s.kill()

def c_drop():
    s = Server('c'); base = now_hour(); table(s, 't', '')
    for h in range(4): s.add('t', base - (9 - h) * HOUR, h * 1000, 1000)
    s.post('/checkpoint'); n = s.one(f"SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('t', {base - 7 * HOUR}) AS n"); s.add('t', base - 9 * HOUR, 50000, 20); s.kill(); s.start()
    keep = list(range(2000, 4000)) + list(range(50000, 50020)); check('C two chunks counted', n == 2, n)
    check('C dropped rows go after a kill, later rows stay', until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == len(keep)), s.one('SELECT COUNT(*) AS c FROM t')); agree(s, 't', keep, 'C')
    check('C the late rows are found by a range', s.one(f'SELECT COUNT(*) AS c FROM t WHERE ts < {base - 8 * HOUR}') == 20)
    s.stop(); s.start(); time.sleep(3); agree(s, 't', keep, 'C after a restart'); s.must('DROP TABLE t'); table(s, 't', ''); s.add('t', base - 9 * HOUR, 0, 30); time.sleep(5); agree(s, 't', range(30), 'C a new table with the same name'); s.kill()

def d_open():
    s = Server('d'); base = now_hour(); table(s, 't', ''); s.add('t', base - 9 * HOUR, 0, 2000); s.add('t', base, 5000, 100)
    reader, writer = Pg(s.p), Pg(s.p); reader.q('BEGIN ISOLATION LEVEL REPEATABLE READ'); first = int(reader.q('SELECT COUNT(*) FROM t')[0][0])
    writer.q('BEGIN'); writer.q(f'INSERT INTO t (ts, v) VALUES ({base - 9 * HOUR}, 9000)'); s.must("SELECT HYPERTABLE_SET_TTL('t', '2h') AS r")
    until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == 100, 30); again = int(reader.q('SELECT COUNT(*) FROM t')[0][0]); others = s.one('SELECT COUNT(*) AS c FROM t')
    ranged = int(reader.q(f'SELECT COUNT(*) FROM t WHERE ts < {base - 8 * HOUR}')[0][0]); check('D an open read keeps its rows', (first, again, ranged) == (2100, 2100, 2000), (first, again, ranged, 'others see', others))
    reader.q('COMMIT'); writer.q('COMMIT'); check('D all expired rows go afterwards', until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == 100), s.one('SELECT COUNT(*) AS c FROM t')); agree(s, 't', range(5000, 5100), 'D')
    check('D the chunk leaves the list', until(lambda: len(s.chunks('t')) == 1), s.chunks('t')); s.kill()

def e_older():
    if not OLD: return print('NOT RUN E: no older binary given')
    s = Server('e', OLD); base = now_hour(); table(s, 't'); table(s, 'u', '')
    for t in 'tu':
        for h in range(3): s.add(t, base - (9 - h) * HOUR, h * 1000, 1000)
        s.add(t, base, 5000, 50)
    s.q(f"SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('u', {base - 8 * HOUR}) AS n"); every = list(range(3000)) + list(range(5000, 5050)); s.stop(); s.start(BIN); time.sleep(8)
    agree(s, 't', every, 'E an old TTL deletes nothing'); agree(s, 'u', every, 'E chunks dropped by the old version lose no row')
    r = s.q("SELECT HYPERTABLE_SWEEP_EXPIRED('t') AS n"); check('E a sweep is refused without the confirmation', not r.get('ok') and 'HYPERTABLE_SET_TTL' in str(r), r)
    print('     red.retention:', json.dumps([r for r in s.rows('SELECT * FROM red.retention') if 't' in map(str, r.values())])[:400]); print('     warned in the log:', 'deletes no rows yet' in (s.dir / 'server.log').read_text(errors='replace'))
    for again in (2, 3): s.stop(); s.start(BIN); time.sleep(5); agree(s, 't', every, f'E start {again}, an old TTL still deletes nothing')
    s.stop(); s.start(OLD); check('E going back without the confirmation', s.ids('t') == every, len(s.ids('t'))); s.stop(); s.start(BIN)
    s.must("SELECT HYPERTABLE_SET_TTL('t', '2h') AS r"); check('E the TTL works after SET_TTL', until(lambda: s.one('SELECT COUNT(*) AS c FROM t') == 50), s.one('SELECT COUNT(*) AS c FROM t')); agree(s, 't', range(5000, 5050), 'E confirmed'); agree(s, 'u', every, 'E the other table')
    s.stop(); s.start(OLD); check('E going back after the deletion', s.ids('t') == list(range(5000, 5050)), len(s.ids('t'))); s.add('t', base, 6000, 5); check('E the older version still writes', s.one('SELECT COUNT(*) AS c FROM t') == 55); s.kill()

def h_plain(first):
    """A hypertable with a TTL is dropped and a plain table takes its name (B-702): its old dates must stay."""
    who = 'old folder' if first == OLD else 'new folder'; s = Server('p-' + who[:3], first); base = now_hour(); table(s, 't'); s.add('t', base, 0, 50)
    s.must('DROP TABLE t'); s.must('CREATE TABLE t (ts INT, v INT)'); s.add('t', base - 900 * HOUR, 100, 2000); s.add('t', base, 5000, 50); every = list(range(100, 2100)) + list(range(5000, 5050))
    for start in range(3):
        s.stop(); s.start(BIN); time.sleep(8); got = s.ids('t'); check(f'H {who}, start {start + 1}: a plain table keeps its old dates', got == every, len(got))
    s.add('t', base - 800 * HOUR, 7000, 10); time.sleep(8); got = s.ids('t'); check(f'H {who}: late old dates stay too', got == every + list(range(7000, 7010)), len(got))
    r = s.q('SELECT HYPERTABLE_SWEEP_ALL_EXPIRED() AS n'); time.sleep(5); got = s.ids('t'); check(f'H {who}: a sweep of everything deletes nothing', len(got) == len(every) + 10, (len(got), str(r)[:120])); s.stop(); out = top / 'p.jsonl'
    for args in (['dump', '--path', str(s.db), '-o', str(out)], ['restore', '--path', str(top / 'r.rdb'), '-i', str(out)]):
        r = subprocess.run([BIN, *args], capture_output=True, text=True, env=clean(), timeout=300); check(f'H {who}: red {args[0]}', r.returncode == 0, r.stderr[-300:])
    to = top / ('q-' + who[:3]); to.mkdir()
    for f in top.glob('r.rdb*'): f.rename(to / f.name.replace('r.rdb', 'd.rdb'))
    s = Server('q-' + who[:3]); time.sleep(8); got = s.ids('t'); check(f'H {who}: after a restore', len(got) == len(every) + 10, len(got)); s.kill()

def f_dump():
    s = Server('f'); base = now_hour(); table(s, 't'); s.add('t', base, 0, 40); s.stop(); out = top / 'f.jsonl'
    for args in (['dump', '--path', str(s.db), '-o', str(out)], ['restore', '--path', str(top / 'g.rdb'), '-i', str(out)]):
        r = subprocess.run([BIN, *args], capture_output=True, text=True, env=clean(), timeout=300); check(f'F red {args[0]}', r.returncode == 0, r.stderr[-300:])
    (top / 'g').mkdir()
    for f in top.glob('g.rdb*'): f.rename(top / 'g' / f.name.replace('g.rdb', 'd.rdb'))
    s = Server('g'); s.add('t', base - 9 * HOUR, 100, 40); time.sleep(6); print('     rows after a restore, 40 of them expired:', s.one('SELECT COUNT(*) AS c FROM t'), '| 80: a restore does not confirm, 40: it does'); s.kill()

def g_wrong():
    s = Server('h'); base = now_hour(); table(s, 't'); s.add('t', base, 0, 100)
    for sql in (f"SELECT HYPERTABLE_SWEEP_EXPIRED('t', {time.time_ns() + 99 * HOUR}) AS n", f'SELECT HYPERTABLE_SWEEP_ALL_EXPIRED({time.time_ns() + 99 * HOUR}) AS n', "SELECT HYPERTABLE_SET_TTL('t', 0) AS r", "SELECT HYPERTABLE_SET_TTL('t', '0s') AS r", "SELECT HYPERTABLE_SET_TTL('t', 'soon') AS r", "SELECT HYPERTABLE_SET_TTL('t', -5) AS r", "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('t', -1) AS n", "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('t', 'now') AS n"):
        r = s.q(sql); check(f'G refused: {sql[7:70]}', not r.get('ok'), r)
    time.sleep(3); agree(s, 't', range(100), 'G'); s.kill()

def h_new(): h_plain(BIN)
def h_old(): h_plain(OLD)

try:
    for part in (a_ttl, b_kills, c_drop, d_open, e_older, f_dump, g_wrong, h_new, h_old):
        if os.environ.get('ONLY') and part.__name__[0] not in os.environ['ONLY']: continue
        try: part()
        except Exception as e: check(f'{part.__name__} ran to its end', False, repr(e))
        for server in Server.all:
            if server.proc.poll() is None: server.proc.kill(); server.proc.wait(60)
finally:
    print(f"{'FAIL' if bad else 'PASS'}: {len(bad)} problems"); shutil.rmtree(top, ignore_errors=True)
sys.exit(1 if bad else 0)
