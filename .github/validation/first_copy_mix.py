# usage: python first_copy_mix.py <red primary> <red replica> <tables> [stop|write] [port]
# B-508: first copy with two versions; "write": the primary gets writes during a slow copy, then all rows are compared; "gap": more changes during the copy than the primary keeps for a replica (100,000); "stop" kills the replica in the middle of the copy and starts it again. env LIMIT: message limit of both sides
import http.client, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
A, B, N = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3]); STOP = 'stop' in sys.argv; WRITE = 'write' in sys.argv; GAP = 'gap' in sys.argv; P = int(sys.argv[-1]) if len(sys.argv) > 4 and sys.argv[-1].isdigit() else 18840
d = tempfile.mkdtemp(prefix='fm-'); bad = False
def call(port, path, body):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=120); c.request('POST', path, body, {'Content-Type': 'application/json'}); r = c.getresponse(); return r.status, r.read()
def q(port, s):
    st, b = call(port, '/query', json.dumps({'query': s})); return json.loads(b) if st == 200 else (st, b[:200])
def launch(exe, name, port, *more):
    log = open(os.path.join(d, name + '.log'), 'ab'); env = {k: v for k, v in os.environ.items() if not k.upper().startswith('RED')}
    if os.environ.get('LANES'): env['REDDB_WAL_LANES'] = os.environ['LANES']
    if os.environ.get('LIMIT'): env['REDDB_GRPC_MAX_MESSAGE_BYTES'] = os.environ['LIMIT']
    return subprocess.Popen([exe, 'server', '--path', os.path.join(d, name, 'data.rdb'), '--http-bind', '127.0.0.1:%d' % port, '--grpc-bind', '127.0.0.1:%d' % (port + 1), '--wire-bind', '127.0.0.1:%d' % (port + 2), *more], stdout=log, stderr=log, env=env)
def up(p, port):
    for _ in range(600):
        if p.poll() is not None: return False
        try:
            if 'result' in q(port, 'SELECT 1 AS x'): return True
        except OSError: pass
        time.sleep(.2)
    return False
slow = STOP or WRITE or GAP; sent = 0; go = threading.Event(); go.set()
def pump(a, b, count):
    global sent
    try:
        while x := a.recv(65536):
            b.sendall(x)
            if count:
                sent += len(x); go.wait()
                if slow: time.sleep(.01)
    except OSError: pass
    for s in (a, b):
        try: s.close()
        except OSError: pass
def proxy():
    l = socket.create_server(('127.0.0.1', P + 5))
    while True:
        c, _ = l.accept(); s = socket.create_connection(('127.0.0.1', P + 1))
        threading.Thread(target=pump, args=(c, s, 0), daemon=True).start(); threading.Thread(target=pump, args=(s, c, 1), daemon=True).start()
def rest(): return sorted((f, os.path.getsize(os.path.join(d, 'r', f))) for f in os.listdir(os.path.join(d, 'r'))) if os.path.isdir(os.path.join(d, 'r')) else []
def count(port, i):
    y = q(port, 'SELECT COUNT(*) AS n FROM t%d' % i); return y['result']['records'][0]['values']['n'] if isinstance(y, dict) else -1
p = r = None
try:
    p = launch(A, 'p', P, '--role', 'primary'); assert up(p, P)
    for i in range(N):
        for s in ('CREATE TABLE t%d (id INT PRIMARY KEY, a TEXT, b TEXT)', "INSERT INTO t%d (id, a, b) VALUES (1, 'a', 'b'), (2, 'c', 'd'), (3, 'e', 'f')"):
            x = q(P, s % i); assert isinstance(x, dict), x
    call(P, '/checkpoint', '{}'); print(N, 'tables,', os.path.getsize(os.path.join(d, 'p', 'data.rdb')), 'bytes')
    threading.Thread(target=proxy, daemon=True).start()
    more = ('--role', 'replica', '--primary-addr', 'http://127.0.0.1:%d' % (P + 5))
    if STOP:
        r = launch(B, 'r', P + 10, *more)
        while sent < 20_000_000 and r.poll() is None: time.sleep(.02)
        r.kill(); r.wait(); slow = False; print('killed after', sent, 'bytes, folder:', rest())
        assert not os.path.exists(os.path.join(d, 'r', 'data.rdb')), 'the copy was already complete'
        q(P, 'INSERT INTO t0 (id, a, b) VALUES (4, \'g\', \'h\')')
    r = launch(B, 'r', P + 10, *more); made = 0
    if WRITE:
        q(P, 'CREATE TABLE w (id INT PRIMARY KEY, n INT)'); alive = threading.Event()
        threading.Thread(target=lambda: up(r, P + 10) and alive.set(), daemon=True).start(); t = time.time()
        while not alive.is_set() and r.poll() is None and time.time() - t < 100:
            made += 1
            for x in ('INSERT INTO w (id, n) VALUES (%d, 0)' % made, 'UPDATE w SET n = n + 1 WHERE id %% 7 = %d' % (made % 7), 'DELETE FROM w WHERE id = %d' % (made - 9)): assert isinstance(q(P, x), dict), x
        slow = False; print(made, 'rounds of writes during', round(time.time() - t), 's')
    if GAP:
        q(P, 'CREATE TABLE w (id INT, n INT)')
        while sent < 5_000_000 and r.poll() is None: time.sleep(.02)
        go.clear(); t = time.time()
        for i in range(0, 130000, 500): x = q(P, 'INSERT INTO w (id, n) VALUES ' + ', '.join('(%d, 0)' % k for k in range(i, i + 500))); assert isinstance(x, dict), x
        call(P, '/checkpoint', '{}'); print('130,000 rows written during the copy in', round(time.time() - t), 's'); slow = False; go.set()
    if not up(r, P + 10): print('REPLICA DOES NOT START:', open(os.path.join(d, 'r.log'), encoding='utf-8', errors='replace').read()[-400:]); sys.exit(1)
    q(P, "INSERT INTO t1 (id, a, b) VALUES (5, 'later', 'x')")
    want = {0: 4 if STOP else 3, 1: 4}
    for _ in range(60):
        if count(P + 10, 1) == 4 and count(P + 10, 0) == want[0]: break
        time.sleep(1)
    if GAP:
        def rows(port): y = q(port, 'SELECT COUNT(*) AS n FROM w'); return y['result']['records'][0]['values']['n'] if isinstance(y, dict) else str(y)[:120]
        old = None
        for _ in range(180):
            c = http.client.HTTPConnection('127.0.0.1', P + 10, timeout=60); c.request('GET', '/replication/status'); a = c.getresponse().read().decode(errors='replace')
            now = (rows(P + 10), count(P + 10, 1), a[:700])
            if now[:2] != (old or [0])[:2]: print(round(time.time() - t), 's', now, flush=True); old = now
            if now[0] == rows(P) and now[1] == 4: break
            time.sleep(1)
        bad = now[0] != rows(P); print('END', now, 'primary has', rows(P)); print('data files:', [f for f, _ in rest()])
        log = open(os.path.join(d, 'r.log'), encoding='utf-8', errors='replace').read()
        print('switches in the log:', log.count('completed online SwapDb rebootstrap'), 'failed:', log.count('cannot switch to its new copy'))
    if WRITE:
        def table(port): y = q(port, 'SELECT id, n FROM w'); return sorted((v['values']['id'], v['values']['n']) for v in y['result']['records']) if isinstance(y, dict) else y
        for _ in range(60):
            if table(P) == table(P + 10): break
            time.sleep(1)
        bad = table(P) != table(P + 10); print('written table equal:', table(P) == table(P + 10), len(table(P)), 'rows')
    ok = sum(count(P + 10, i) == want.get(i, 3) for i in range(N)); print('REPLICA STARTS, complete tables %d of %d, later write %s' % (ok, N, count(P + 10, 1) == 4), 'left:', [f for f, _ in rest() if 'first-copy' in f or f.startswith('.tmp')])
    sys.exit(ok != N or bad)
finally:
    for x in (p, r):
        if x: x.kill(); x.wait()
    if os.environ.get('LOGS'): [print('----', x, open(os.path.join(d, x + '.log'), encoding='utf-8', errors='replace').read()[-3000:]) for x in ('p', 'r')]
    time.sleep(.5); shutil.rmtree(d, ignore_errors=True)
