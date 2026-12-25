"""B-746: is an UPDATE by key still fast once more than 2 million rows of a table were updated?
python3 -I updates.py <red> [rows=2500000] [MiB=8192] [rows per UPDATE=5000]   loopback, made-up data
Loads the rows with a checkpoint every 500,000 (without them v1.62.24 stops at B-741), updates all of them in parts with one client (4 at once read the whole table each time and pass the 30 s limit), and between the steps times single UPDATEs and SELECTs by primary key of rows updated before. Then a checkpoint, a restart, a kill."""
import http.client, json, multiprocessing as mp, os, pathlib, random, re, shutil, signal, socket, subprocess, sys, tempfile, time
mp.set_start_method('fork')
BIN = sys.argv[1]; ROWS = int(sys.argv[2]) if len(sys.argv) > 2 else 2_500_000; MIB = int(sys.argv[3]) if len(sys.argv) > 3 else 8192; PART = int(sys.argv[4]) if len(sys.argv) > 4 else 5000
top = pathlib.Path(tempfile.mkdtemp(prefix='upd-', dir=os.environ.get('TMPDIR'))); p = None; port = 0
def ask(c, sql, path='/query'): c.request('POST', path, json.dumps({'query': sql}), {'content-type': 'application/json'}); return json.loads(c.getresponse().read() or b'{}')
def conn(): return http.client.HTTPConnection('127.0.0.1', port, timeout=900)
def start():
    global p, port; s = socket.socket(); s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]; s.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; env['REDDB_MEMORY_BUDGET'] = f'{MIB}MiB'; t = time.time()
    p = subprocess.Popen([BIN, 'server', '--path', str(top / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{port}', '--http-handler-timeout-ms', '600000'], env=env, stdout=open(top / 'log', 'a'), stderr=subprocess.STDOUT)
    while True:
        time.sleep(.05); assert p.poll() is None, open(top / 'log').read()[-800:]
        try: ask(conn(), 'SELECT 1 AS x'); return time.time() - t
        except OSError: assert time.time() - t < 600
def load(k, a, b, out):
    c = conn()
    for i in range(a + k * 1000, b, 4000):
        r = ask(c, 'INSERT INTO t (id, n, note) VALUES ' + ','.join(f"({j},0,'note {j * 7919 % 1000003}')" for j in range(i, min(i + 1000, b)))); assert r.get('ok'), r
    out.put(0)
def update(k, a, b, out):
    c = conn(); longest = 0
    for i in range(a + k * PART, b, PART):
        while True:
            t = time.time(); r = ask(c, f'UPDATE t SET n = n + 1 WHERE id >= {i} AND id < {min(i + PART, b)}'); longest = max(longest, time.time() - t)
            if r.get('ok'): assert r.get('affected_rows', r.get('result', {}).get('affected_rows', PART)) == min(PART, b - i), str(r)[:300]; break
            assert 'conflict' in str(r), r
    out.put(longest)
def many(f, *a, n=4): q = mp.Queue(); ps = [mp.Process(target=f, args=(k, *a, q)) for k in range(n)]; [x.start() for x in ps]; g = [q.get(timeout=5000) for _ in ps]; [x.join() for x in ps]; return max(g)
def single(done, what):
    c = conn(); g = random.Random(done); ups, sels = [], []
    for _ in range(30):
        i = g.randrange(max(done, 1)); t = time.perf_counter(); r = ask(c, f'UPDATE t SET n = n + 1 WHERE id = {i}'); ups.append(time.perf_counter() - t); assert r.get('ok'), r
        t = time.perf_counter(); r = ask(c, f'SELECT n FROM t WHERE id = {i}'); sels.append(time.perf_counter() - t); assert len(r['result']['records']) == 1, r
        if sum(ups) > 90: break
    rss = int(re.search(r'VmRSS:\s+(\d+)', open(f'/proc/{p.pid}/status').read())[1]) / 1024
    print(f'{what:<34} UPDATE by key 50% {sorted(ups)[len(ups) // 2] * 1e3:8.2f} ms, longest {max(ups) * 1e3:8.1f} ms ({len(ups)} tried); SELECT by key 50% {sorted(sels)[len(sels) // 2] * 1e3:7.2f} ms, longest {max(sels) * 1e3:7.1f} ms; memory {rss:.0f} MiB', flush=True)
try:
    start(); r = ask(conn(), 'CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)'); assert r.get('ok'), r
    t = time.time(); [(many(load, a, min(a + 500_000, ROWS)), ask(conn(), '', '/checkpoint')) for a in range(0, ROWS, 500_000)]; print(f'{BIN.split("/")[-1]}, {MIB} MiB, {ROWS} rows loaded in {time.time() - t:.0f} s', flush=True); r = ask(conn(), 'CREATE INDEX t_id ON t (id) USING BTREE'); assert r.get('ok'), r; t = time.time(); ask(conn(), '', '/checkpoint'); print(f'checkpoint {time.time() - t:.0f} s', flush=True); single(ROWS, 'nothing updated')
    step = 250_000
    for a in range(0, ROWS, step):
        t = time.time(); w = many(update, a, min(a + step, ROWS), n=1); done = min(a + step, ROWS); print(f'  {step} rows updated in {time.time() - t:.0f} s, longest {w:.1f} s', flush=True)
        if done % 500_000 == 0 or done >= 1_900_000: single(done, f'{done} rows updated')
    t = time.time(); ask(conn(), '', '/checkpoint'); single(ROWS, f'after a checkpoint ({time.time() - t:.0f} s)')
    p.send_signal(signal.SIGTERM); p.wait(600); took = start(); single(ROWS, f'after a restart ({took:.1f} s)'); single(ROWS, 'again')
    p.kill(); p.wait(60); took = start(); single(ROWS, f'after a kill ({took:.1f} s)')
except Exception as e: print(f'{type(e).__name__}: {str(e)[:400]}', flush=True)
finally:
    if p and p.poll() is None: p.kill(); p.wait(60)
    shutil.rmtree(top, ignore_errors=True)
