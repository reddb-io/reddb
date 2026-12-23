"""B-741: do inserts and lookups by primary key stay fast during and after a large load, and after a kill?
python3 -I load.py <red,red,...> [MiB,MiB=512,8192] [rows=3000000] [writers=8] [int|text]   loopback, made-up data, INSERTs of 500 rows into a table with a primary key
Per limit and program: load (rows/s, longest INSERT, peak memory), 200 lookups by key, 20 INSERTs of 500 rows, duplicates; then kill -9, start (seconds), count, the same again; then a normal stop.
FAIL: an INSERT over 10 s, a lookup over 200 ms, a row lost, a duplicate accepted, or more memory than the limit + 10%."""
import http.client, json, multiprocessing as mp, os, pathlib, random, re, shutil, signal, socket, subprocess, sys, tempfile, time
mp.set_start_method('fork')
BINS = sys.argv[1].split(','); MIBS = [int(x) for x in (sys.argv[2] if len(sys.argv) > 2 else '512,8192').split(',')]; ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 3_000_000; WRITERS = int(sys.argv[4]) if len(sys.argv) > 4 else 8; TEXT = sys.argv[5:] == ['text']; key = lambda j: f"'customer-{j * 7919 % 100000007:09d}-{j}'" if TEXT else str(j); bad = 0
class Server:
    def __init__(self, b, top, mib):
        s = socket.socket(); s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]; s.close(); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; env['REDDB_MEMORY_BUDGET'] = f'{mib}MiB'
        self.log = open(top / 'log', 'a'); t = time.time(); self.p = subprocess.Popen([b, 'server', '--path', str(top / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{self.port}'], env=env, stdout=self.log, stderr=self.log)
        while True:
            time.sleep(.05); assert self.p.poll() is None, open(top / 'log').read()[-800:]
            try: ask(self.conn(), 'SELECT 1 AS x'); break
            except OSError: assert time.time() - t < 600
        self.took = time.time() - t
    def conn(self): return http.client.HTTPConnection('127.0.0.1', self.port, timeout=600)
    def peak(self): return int(re.search(r'VmHWM:\s+(\d+)', open(f'/proc/{self.p.pid}/status').read())[1]) / 1024
    def stop(self, sig): self.p.send_signal(sig); self.p.wait(600); self.log.close()
def ask(c, sql): c.request('POST', '/query', json.dumps({'query': sql}), {'content-type': 'application/json'}); return json.loads(c.getresponse().read())
def insert(first, n=500): return 'INSERT INTO t (id, grp, amount, note) VALUES ' + ','.join(f"({key(j)},{j % 97},{j * 7 % 10007},'note {j * 7919 % 1000003}')" for j in range(first, first + n))
def load(port, k, out):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=600); waits, refused = [], 0
    for i in range(k * 500, ROWS, WRITERS * 500):
        while True:
            t = time.perf_counter(); r = ask(c, insert(i)); waits.append(time.perf_counter() - t)
            if r.get('ok'): break
            refused += 1; time.sleep(.2); assert refused < 200, r
    out.put((waits, refused))
def after(s, first, what):
    global bad; c = s.conn(); g = random.Random(5); looks, ins = [], []
    for _ in range(200):
        i = g.randrange(ROWS); t = time.perf_counter(); r = ask(c, f'SELECT grp FROM t WHERE id = {key(i)}'); looks.append(time.perf_counter() - t); assert [x['values']['grp'] for x in r['result']['records']] == [i % 97], (i, r)
        if sum(looks) > 60: break
    for k in range(20):
        t = time.perf_counter(); r = ask(c, insert(first + k * 500)); ins.append(time.perf_counter() - t); assert r.get('ok'), r
        if sum(ins) > 120: break
    twice = [i for i in (0, ROWS // 2, ROWS - 1, first) if ask(c, insert(i, 1)).get('ok')]; n = ask(c, 'SELECT COUNT(*) AS n FROM t')['result']['records'][0]['values']['n']; want = first + len(ins) * 500; ok = max(ins) < 10 and max(looks) < .2 and not twice and n == want; bad += not ok
    print(f'   {what:<12} lookup by key 50% {sorted(looks)[len(looks) // 2] * 1e3:.2f} ms, longest {max(looks) * 1e3:.1f} ms; INSERT of 500 rows 50% {sorted(ins)[len(ins) // 2] * 1e3:.1f} ms, longest {max(ins) * 1e3:.0f} ms; duplicates accepted {len(twice)}; rows {n} of {want}  {"PASS" if ok else "FAIL"}', flush=True); return want
for mib in MIBS:
    for b in BINS:
        top = pathlib.Path(tempfile.mkdtemp(prefix='load-', dir=os.environ.get('TMPDIR'))); s = None
        try:
            s = Server(b, top, mib); r = ask(s.conn(), f'CREATE TABLE t (id {"TEXT" if TEXT else "INTEGER"} PRIMARY KEY, grp INTEGER, amount INTEGER, note TEXT)'); assert r.get('ok'), r
            q = mp.Queue(); t = time.time(); ps = [mp.Process(target=load, args=(s.port, k, q)) for k in range(WRITERS)]; [p.start() for p in ps]; got = [q.get(timeout=3000) for _ in ps]; took = time.time() - t; w = sorted(x for g in got for x in g[0]); ok = w[-1] < 10 and s.peak() < mib * 1.1; bad += not ok
            print(f'{mib:>5} MiB {pathlib.Path(b).name}\n   load         {ROWS / took:.0f} rows/s, INSERT 50% {w[len(w) // 2] * 1e3:.1f} ms, 99% {w[int(len(w) * .99)] * 1e3:.0f} ms, longest {w[-1]:.2f} s, refused {sum(g[1] for g in got)}, peak memory {s.peak():.0f} MiB  {"PASS" if ok else "FAIL"}', flush=True)
            n = after(s, ROWS, 'after load'); s.stop(signal.SIGKILL); s = Server(b, top, mib); print(f'   kill, start  {s.took:.1f} s, memory {s.peak():.0f} MiB', flush=True); n = after(s, n, 'after kill')
            t = time.time(); s.stop(signal.SIGTERM); stop = time.time() - t; s = Server(b, top, mib); print(f'   stop {stop:.1f} s, start {s.took:.1f} s', flush=True); after(s, n, 'after a stop')
        except Exception as e: bad += 1; print(f'   {type(e).__name__}: {str(e)[:300]}  FAIL', flush=True)
        finally:
            if s and s.p.poll() is None: s.p.kill(); s.p.wait(60)
            shutil.rmtree(top, ignore_errors=True)
print('PASS' if not bad else f'FAIL ({bad})'); sys.exit(bool(bad))
