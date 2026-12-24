"""B-543: what do 8 writers feel while many expired rows are removed?   python3 pace8.py <red> [expired rows=1000000] [seconds per phase=60]
Phases: writers alone; removal and writers. Once with the writers in the same table, once in another one. Made-up data, loopback."""
import http.client, json, os, pathlib, shutil, socket, subprocess, sys, tempfile, threading, time
BIN = sys.argv[1]; N = int(sys.argv[2]) if len(sys.argv) > 2 else 10**6; LAST = int(sys.argv[3]) if len(sys.argv) > 3 else 60; HOUR = 3600 * 10**9
for where in ('other', 't'):
    d = pathlib.Path(tempfile.mkdtemp(prefix='pace8-', dir=os.environ.get('TMPDIR'))); s = socket.socket(); s.bind(('127.0.0.1', 0)); h = s.getsockname()[1]; s.close()
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; log = open(d / 'log', 'w'); srv = subprocess.Popen([BIN, 'server', '--path', str(d / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{h}'], env=env, stdout=log, stderr=log)
    def call(c, path, body): c.request('POST', path, body, {'content-type': 'application/json'}); return c.getresponse().read()
    def q(sql, c=None):
        own = c or http.client.HTTPConnection('127.0.0.1', h, timeout=600)
        try: return json.loads(call(own, '/query', json.dumps({'query': sql}).encode()))
        finally: c or own.close()
    def must(sql): r = q(sql); assert r.get('ok'), (sql[:100], r); return r
    size = lambda: sum(f.stat().st_size for f in d.rglob('*') if f.is_file() and f.name != 'log') / 1e6
    try:
        for _ in range(300):
            time.sleep(.1)
            try: q('SELECT 1 AS x'); break
            except OSError: assert srv.poll() is None
        base = time.time_ns() // HOUR * HOUR
        for t in ('t', 'other'): must(f"CREATE HYPERTABLE {t} TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        t0 = time.time()
        for i in range(0, N, 2000): must('INSERT INTO t (ts, v) VALUES ' + ','.join(f'({base - (9 - k * 3 // N) * HOUR + k}, {k})' for k in range(i, i + 2000)))
        call(http.client.HTTPConnection('127.0.0.1', h, timeout=600), '/checkpoint', b''); print(f'== writers in `{where}`: {N} expired rows loaded in {time.time() - t0:.0f} s, {size():.0f} MB', flush=True)
        for phase in ('writers alone', 'with the removal'):
            if phase != 'writers alone': must("SELECT HYPERTABLE_SET_TTL('t', '2h') AS r")
            waits, bad, end = [], [], time.time() + LAST
            def writer(w):
                c = http.client.HTTPConnection('127.0.0.1', h, timeout=600); k = 0
                while time.time() < end:
                    a = time.time(); r = q(f'INSERT INTO {where} (ts, v) VALUES ({time.time_ns()}, {10**8 + w * 10**6 + k})', c); waits.append(time.time() - a); k += 1
                    if not r.get('ok'): bad.append(str(r)[:150])
            before = must(f'SELECT COUNT(*) AS c FROM t WHERE ts < {base - 2 * HOUR}')['result']['records'][0]['values']['c']; ts = [threading.Thread(target=writer, args=(w,)) for w in range(8)]; [x.start() for x in ts]; [x.join() for x in ts]
            left = must(f'SELECT COUNT(*) AS c FROM t WHERE ts < {base - 2 * HOUR}')['result']['records'][0]['values']['c']; w = sorted(waits)
            print(f'{phase:<17} {len(w) / LAST:7.0f} writes/s, 50% {w[len(w) // 2] * 1e3:.1f} ms, 99% {w[int(len(w) * .99)] * 1e3:.1f} ms, longest {w[-1] * 1e3:.0f} ms, over 1 s: {sum(x > 1 for x in w)}, refused {len(bad)} {bad[:1]}; removed {before - left} rows, {size():.0f} MB', flush=True)
    finally: srv.kill(); srv.wait(); log.close(); shutil.rmtree(d, ignore_errors=True)
