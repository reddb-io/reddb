"""B-741: reads and writes by key of a SMALL table, before and after.  python3 -I small_key.py <before,after> [seconds=4] [rounds=8] [rows=10000]   loopback, made-up data; the programs take turns, each round has a new database."""
import http.client, json, multiprocessing as mp, os, pathlib, shutil, socket, statistics, subprocess, sys, tempfile, time
mp.set_start_method('fork')
BINS = sys.argv[1].split(','); SECONDS = float(sys.argv[2]) if len(sys.argv) > 2 else 4; ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 8; ROWS = int(sys.argv[4]) if len(sys.argv) > 4 else 10000
FORMS = {
    'read by key': lambda i, k: f'SELECT id, v FROM t WHERE id = {i * 7919 % ROWS}',
    'read, no row': lambda i, k: f'SELECT id, v FROM t WHERE id = {-i}',
    'insert 1': lambda i, k: f'INSERT INTO t (id, g, v) VALUES ({i}, 1, 2)',
    'insert 100': lambda i, k: 'INSERT INTO t (id, g, v) VALUES ' + ','.join(f'({i * 100 + n + 10**15}, 1, 2)' for n in range(100)),
    'update by key': lambda i, k: f'UPDATE t SET v = v + 1 WHERE id = {(i * 8 + k % 10) * 7919 % ROWS}',
}
def ask(c, sql): c.request('POST', '/query', json.dumps({'query': sql}), {'content-type': 'application/json'}); return json.loads(c.getresponse().read())
def client(port, form, k, out):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=60); n = 0; i = k * 10**11 + int(time.time() * 10**6) % 10**10; times = []; end = time.perf_counter() + SECONDS
    while True:
        a = time.perf_counter()
        if a > end: break
        r = ask(c, FORMS[form](i, k)); assert r.get('ok'), r; times.append(time.perf_counter() - a); i += 1; n += 1
    out.put((n, times))
result = {}
for r in range(ROUNDS):
    for b in BINS if r % 2 == 0 else BINS[::-1]:
        d = pathlib.Path(tempfile.mkdtemp(prefix='sort-', dir=os.environ.get('TMPDIR'))); s = socket.socket(); s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]; s.close()
        env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; log = open(d / 'log', 'w'); srv = subprocess.Popen([b, 'server', '--path', str(d / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{port}'], env=env, stdout=log, stderr=log)
        try:
            for _ in range(200):
                time.sleep(.1)
                try: c = http.client.HTTPConnection('127.0.0.1', port, timeout=60); ask(c, 'SELECT 1 AS x'); break
                except OSError: assert srv.poll() is None
            for x in ('CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, v INT)', 'INSERT INTO t (id, g, v) VALUES ' + ','.join(f'({i}, {i % 10}, {i * 7919 % 1000})' for i in range(ROWS))): a = ask(c, x); assert a.get('ok'), a
            for form in FORMS:
                for n in (1, 8):
                    q = mp.Queue(); ps = [mp.Process(target=client, args=(port, form, k + 1 + r * 10, q)) for k in range(n)]; [p.start() for p in ps]; got = [q.get(timeout=120) for _ in ps]; [p.join() for p in ps]
                    result.setdefault((form, n, b), []).append((sum(x[0] for x in got) / SECONDS, statistics.median(t for x in got for t in x[1]) * 1e6))
        finally: srv.kill(); srv.wait(30); log.close(); shutil.rmtree(d, ignore_errors=True)
print(f'rows {ROWS}, {ROUNDS} rounds of {SECONDS} s; per second (median of the rounds) and median time')
for form in FORMS:
    for n in (1, 8):
        per = [[x[0] for x in result[form, n, b]] for b in BINS]; ratio = [b / a - 1 for a, b in zip(per[0], per[-1])]
        print(f'{form:<14}{n:>2} clients ' + ''.join(f'{statistics.median(x[0] for x in result[form, n, b]):>10.0f}/s {statistics.median(x[1] for x in result[form, n, b]):>7.0f} us' for b in BINS) + f'   change {(statistics.median(per[-1]) / statistics.median(per[0]) - 1) * 100:+.1f}%, per round {min(ratio) * 100:+.1f}% to {max(ratio) * 100:+.1f}%')
