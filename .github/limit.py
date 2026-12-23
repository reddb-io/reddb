"""B-724: the time limit of a request ends during a large statement. Does the server finish the rest, and what does a client that repeats it get?
python3 -I limit.py <red> [rows=20000] [limits in ms, or in % of the time the statement needs=200,600,1200,2000,3000]     loopback, made-up data"""
import collections, http.client, json, os, pathlib, shutil, socket, subprocess, sys, tempfile, time
BIN = sys.argv[1]; ROWS = int(sys.argv[2]) if len(sys.argv) > 2 else 20000; LIMITS = (sys.argv[3] if len(sys.argv) > 3 else '200,600,1200,2000,3000').split(',')
def run(limit, sql, table, only_time=False):
    top = pathlib.Path(tempfile.mkdtemp(prefix='limit-', dir=os.environ.get('TMPDIR'))); p = None
    def start(ms):
        nonlocal p, port
        s = socket.socket(); s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]; s.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}
        p = subprocess.Popen([BIN, 'server', '--path', str(top / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{port}', '--http-handler-timeout-ms', str(ms)], env=env, stdout=log, stderr=log)
        for _ in range(300):
            time.sleep(.1)
            if q('SELECT 1 AS x').get('ok'): return
        sys.exit(open(top / 'log').read()[-600:])
    def q(x):
        c = http.client.HTTPConnection('127.0.0.1', port, timeout=300)
        try: c.request('POST', '/query', json.dumps({'query': x}), {'content-type': 'application/json'}); return json.loads(c.getresponse().read())
        except Exception as e: return {'error': type(e).__name__}
        finally: c.close()
    def values(): # how many rows hold which value; None while a read also runs into the limit
        r = q(f'SELECT n, COUNT(*) AS c FROM {table} GROUP BY n'); return {x['values']['n']: x['values']['c'] for x in r['result']['records']} if r.get('ok') else None
    port = 0; log = open(top / 'log', 'w')
    try:
        start(60000); assert q('CREATE TABLE t (id INT, n INT)').get('ok') and q('CREATE DOCUMENT d').get('ok')
        for i in range(0, ROWS, 1000):
            r = q('INSERT INTO t (id, n) VALUES ' + ','.join(f'({k}, 0)' for k in range(i, i + 1000))) if table == 't' else q('INSERT INTO d DOCUMENT VALUES ' + ','.join(f'({{"id":{k},"n":0}})' for k in range(i, i + 1000))); assert r.get('ok'), r
        time.sleep(1); p.terminate() if os.name != 'nt' else p.kill(); p.wait(60); start(limit); t0 = time.time(); r = q(sql); took = time.time() - t0; seen = []
        if only_time: return took * 1000
        for _ in range(60):
            v = values()
            if v is not None and (not seen or seen[-1] != v): seen.append(v)
            if len(seen) and time.time() - t0 > 12: break
            time.sleep(.2)
        first = seen[-1]; r2 = q(sql); time.sleep(8); v = values(); say = lambda r: 'ok' if r.get('ok') else str(r.get('error_code') or r.get('error'))[:60]
        print(f'{sql}, limit {limit} ms: client got "{say(r)}" after {took:.2f} s; rows by value seen after it: {seen[:4]}{" ..." if len(seen) > 4 else ""}, in the end {first}; repeated: "{say(r2)}", then {v}', flush=True)
    finally: p.kill(); p.wait(60); log.close(); time.sleep(.3); shutil.rmtree(top, ignore_errors=True)
for sql, table in (('UPDATE t SET n = n + 1', 't'), ('UPDATE d SET n = n + 1', 'd'), ('DELETE FROM t', 't')):
    whole = run(300000, sql, table, True) if '%' in ''.join(LIMITS) else 0
    if whole: print(f'{sql}: {whole:.0f} ms without a limit', flush=True)
    for limit in LIMITS: run(max(50, int(whole * int(limit[:-1]) / 100)) if limit.endswith('%') else int(limit), sql, table)
