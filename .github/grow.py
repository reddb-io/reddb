"""B-564: do deleted points give their room back? Steady inserts with a short retention: the file must stop growing.
python3 -I grow.py <red> [seconds=420] [points per second=2000] [retention=30 s]     loopback, made-up data
Two servers take the same inserts: one with ALTER COLLECTION … SET RETENTION, one without (the file that must grow)."""
import http.client, json, os, pathlib, shutil, socket, subprocess, sys, tempfile, time
BIN = sys.argv[1]; SECS = float(sys.argv[2]) if len(sys.argv) > 2 else 420; RATE = int(sys.argv[3]) if len(sys.argv) > 3 else 2000; KEEP = sys.argv[4] if len(sys.argv) > 4 else '30 s'
class Server:
    def __init__(self, keep):
        self.d = pathlib.Path(tempfile.mkdtemp(prefix='grow-', dir=os.environ.get('TMPDIR'))); s = socket.socket(); s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]; s.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}
        self.log = open(self.d / 'log', 'w'); self.p = subprocess.Popen([BIN, 'server', '--path', str(self.d / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{self.port}'], env=env, stdout=self.log, stderr=self.log)
        for _ in range(300):
            time.sleep(.1)
            if self.q('SELECT 1 AS x').get('ok'): break
        for x in ['CREATE TIMESERIES cpu'] + ([f'ALTER COLLECTION cpu SET RETENTION {keep}'] if keep else []): a = self.q(x); assert a.get('ok'), a
    def q(self, x):
        try: c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=120); c.request('POST', '/query', json.dumps({'query': x}), {'content-type': 'application/json'}); return json.loads(c.getresponse().read())
        except OSError as e: return {'error': str(e)}
    def size(self): return sum(f.stat().st_size for f in self.d.iterdir() if f.name.startswith('d.rdb')) / 1e6
    def rows(self): r = self.q('SELECT COUNT(*) AS n FROM cpu'); return next(iter(r['result']['records'][0]['values'].values())) if r.get('ok') else str(r)[:80]
    def end(self): self.p.kill(); self.p.wait(30); self.log.close(); shutil.rmtree(self.d, ignore_errors=True)
servers = {'retention': Server(KEEP), 'without': Server(None)}
try:
    start, n, sizes, nxt = time.time(), 0, [], 0
    while time.time() - start < SECS:
        if n > (time.time() - start) * RATE: time.sleep(.02); continue
        for s in servers.values(): r = s.q('INSERT INTO cpu (metric, value) VALUES ' + ','.join(f"('load {(n + k) % 50}', {n + k}.5)" for k in range(500))); assert r.get('ok'), r
        n += 500
        if time.time() - start >= nxt: nxt += 30; row = [round(s.size(), 1) for s in servers.values()]; sizes.append(row[0]); print(f'{time.time() - start:5.0f} s, {n:>8} inserted: with retention {row[0]:7.1f} MB, {servers["retention"].rows()} points | without {row[1]:7.1f} MB', flush=True)
    third = len(sizes) // 3; middle, last = max(sizes[third:2 * third]), max(sizes[2 * third:]); print(f'highest size in the middle third {middle} MB, in the last third {last} MB: {"PASS" if last <= middle * 1.15 else "FAIL"}'); time.sleep(75); print('75 s after the last insert:', servers['retention'].rows(), 'points left,', round(servers['retention'].size(), 1), 'MB')
finally: [s.end() for s in servers.values()]
