"""B-724: is a large statement all or nothing when the server is killed in the middle?   python3 -I whole.py <red> [rows=20000] [kills per form=4]     loopback, made-up data
Every form runs on fresh copies of one folder. First without a kill (time), then killed at several points; after the start the rows must be all old or all new, and all new if the client got its answer."""
import http.client, json, os, pathlib, shutil, socket, subprocess, sys, tempfile, threading, time
BIN = sys.argv[1]; ROWS = int(sys.argv[2]) if len(sys.argv) > 2 else 20000; KILLS = int(sys.argv[3]) if len(sys.argv) > 3 else 4; TOP = pathlib.Path(tempfile.mkdtemp(prefix='whole-', dir=os.environ.get('TMPDIR')))
class Server:
    def __init__(self, d):
        s = socket.socket(); s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]; s.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; self.log = open(TOP / 'log', 'a')
        self.p = subprocess.Popen([BIN, 'server', '--path', str(d / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{self.port}'], env=env, stdout=self.log, stderr=self.log); t0 = time.time()
        while not self.q('SELECT 1 AS x').get('ok'): assert self.p.poll() is None and time.time() - t0 < 300, open(TOP / 'log').read()[-600:]; time.sleep(.05)
    def q(self, x, c=None, session=None):
        own = c is None; c = c or http.client.HTTPConnection('127.0.0.1', self.port, timeout=600)
        try: c.request('POST', '/query', json.dumps({'query': x}), {'content-type': 'application/json', **({'x-reddb-session': session} if session else {})}); return json.loads(c.getresponse().read())
        except Exception as e: return {'error': type(e).__name__}
        finally: c.close() if own else None
    def n(self, x): r = self.q(x); assert r.get('ok'), (x, r); return next(iter(r['result']['records'][0]['values'].values()))
    def end(self): self.p.kill(); self.p.wait(60); self.log.close()
import struct
class Wire: # RedWire: one connection is one session, for BEGIN … COMMIT
    def __init__(self, p):
        self.s = socket.create_connection(('127.0.0.1', p), 600); self.n = 0; self.s.sendall(b'\xfe\x01'); self.send(0x10, json.dumps({'versions': [1], 'auth_methods': ['anonymous'], 'features': 1, 'client_name': 'x'}).encode()); assert self.recv()[0] == 0x11; self.send(0x13, b'{}'); assert self.recv()[0] == 0x14
    def send(self, kind, body): self.n += 1; self.s.sendall(struct.pack('<IBBHQ', 16 + len(body), kind, 0, 0, self.n) + body)
    def exact(self, n):
        b = bytearray()
        while len(b) < n:
            x = self.s.recv(min(1 << 20, n - len(b)))
            if not x: raise OSError('closed')
            b += x
        return bytes(b)
    def recv(self): size, kind, *_ = struct.unpack('<IBBHQ', self.exact(16)); return kind, self.exact(size - 16)
    def q(self, sql): b = sql.encode(); self.send(0x28, struct.pack('<I', len(b)) + b + struct.pack('<I', 0)); k, b = self.recv(); return json.loads(b) if k == 2 else {'error': b[:200].decode(errors='replace')}
HALF = ROWS // 2
FORMS = { # statements, question, answer before, answer after
 'UPDATE all': (["UPDATE t SET keep = 'z'"], "SELECT COUNT(*) AS n FROM t WHERE keep = 'z'", 0, ROWS), 'UPDATE half, indexed column': ([f'UPDATE t SET v = 7 WHERE id >= {HALF}'], 'SELECT COUNT(*) AS n FROM t WHERE v = 7', 0, ROWS - HALF),
 'DELETE all': (['DELETE FROM t'], 'SELECT COUNT(*) AS n FROM t', ROWS, 0), 'DELETE half': ([f'DELETE FROM t WHERE id >= {HALF}'], 'SELECT COUNT(*) AS n FROM t', ROWS, HALF),
 'INSERT … SELECT': (['INSERT INTO twin (id, a, keep, v) SELECT id, a, keep, v FROM t'], 'SELECT COUNT(*) AS n FROM twin', 0, ROWS), 'UPDATE documents': (['UPDATE d SET score = -1'], 'SELECT COUNT(*) AS n FROM d WHERE score = -1', 0, ROWS),
 'BEGIN, UPDATE all, COMMIT': (['BEGIN', "UPDATE t SET keep = 'z'", 'COMMIT'], "SELECT COUNT(*) AS n FROM t WHERE keep = 'z'", 0, ROWS), 'BEGIN, DELETE all, COMMIT': (['BEGIN', 'DELETE FROM t', 'COMMIT'], 'SELECT COUNT(*) AS n FROM t', ROWS, 0),
 'BEGIN, INSERT … SELECT, COMMIT': (['BEGIN', 'INSERT INTO twin (id, a, keep, v) SELECT id, a, keep, v FROM t', 'COMMIT'], 'SELECT COUNT(*) AS n FROM twin', 0, ROWS)}
only = os.environ.get('FORMS'); wrong = 0
def wire_port(s): return s.wire
class S2(Server):
    def __init__(self, d):
        s = socket.socket(); s.bind(('127.0.0.1', 0)); self.wire = s.getsockname()[1]; s2 = socket.socket(); s2.bind(('127.0.0.1', 0)); self.port = s2.getsockname()[1]; s.close(); s2.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; self.log = open(TOP / 'log', 'a')
        self.p = subprocess.Popen([BIN, 'server', '--path', str(d / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{self.port}', '--wire-bind', f'127.0.0.1:{self.wire}'], env=env, stdout=self.log, stderr=self.log); t0 = time.time()
        while not self.q('SELECT 1 AS x').get('ok'): assert self.p.poll() is None and time.time() - t0 < 300, open(TOP / 'log').read()[-600:]; time.sleep(.05)
try:
    (TOP / 'base').mkdir(); s = S2(TOP / 'base'); must = lambda x: (lambda r: r.get('ok') or sys.exit(f'{x[:120]} {r}'))(s.q(x))
    for x in ('CREATE TABLE t (id INT, a TEXT, keep TEXT, v INT)', 'CREATE TABLE twin (id INT, a TEXT, keep TEXT, v INT)', 'CREATE INDEX t_v ON t (v) USING BTREE', 'CREATE DOCUMENT d'): must(x)
    for i in range(0, ROWS, 1000): must('INSERT INTO t (id, a, keep, v) VALUES ' + ', '.join(f"({k}, 'v{k}', 'keep this text {k}', {k + 1000})" for k in range(i, min(i + 1000, ROWS)))); must('INSERT INTO d DOCUMENT VALUES ' + ', '.join('(' + json.dumps({'id': k, 'score': k, 'note': f'text {k}'}) + ')' for k in range(i, min(i + 1000, ROWS))))
    time.sleep(2); s.p.terminate() if os.name != 'nt' else s.p.kill(); s.p.wait(60); s.log.close()
    for name, (sqls, ask, before, after) in FORMS.items():
        if only and not any(f in name for f in only.split(',')): continue
        need = None; out = []
        for k in range(KILLS + 1):
            d = TOP / 'run'; shutil.copytree(TOP / 'base', d); s = S2(d); assert s.n(ask) == before; w = Wire(s.wire); got = []
            def work():
                for x in sqls:
                    try: got.append(w.q(x))
                    except OSError: got.append({'error': 'closed'}); return
            t = threading.Thread(target=work); t0 = time.time(); t.start()
            if k == 0: t.join(); need = time.time() - t0; n = s.n(ask); assert all(r.get('ok') is not False and 'error' not in r for r in got), got; assert n == after, (name, n, after)
            else:
                time.sleep(need * (k - .4) / KILLS); s.p.kill(); s.p.wait(60); t.join(); s.log.close(); s = S2(d); n = s.n(ask); answered = len(got) == len(sqls) and 'error' not in got[-1]; good = n == after if answered else n in (before, after); wrong += not good; out.append(f"{'ok' if good else 'PART'} {n}{' (answered)' if answered else ''}")
            s.end(); shutil.rmtree(d, ignore_errors=True); time.sleep(.3)
        print(f'{name:<32} {before} -> {after}, {need:5.2f} s; killed: ' + ', '.join(out), flush=True)
    print('PASS' if not wrong else f'FAIL: {wrong} kills left a part of a statement')
finally:
    try: s.p.kill(); s.p.wait(30)
    except Exception: pass
    time.sleep(.5); shutil.rmtree(TOP, ignore_errors=True)
