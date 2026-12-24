# python bitmap.py OUT.json BEFORE AFTER PUBLISHED   B-693: an index made with USING BITMAP. Writes before and after (same build settings), then a folder of the published version: opened by AFTER, back, and forth again. Every answer is checked against all rows.
import http.client, json, os, random, shutil, signal, statistics, subprocess, sys, threading, time
out, before, after, published = sys.argv[1:5]; SCALE = int(os.environ.get('ROWS', '1000000')); SECONDS = 5 if SCALE > 100000 else 1; result = {}; port = 19200; bad = []
STATUS = ['paid', 'open', 'sent', 'done', 'late', 'held', 'void', 'refunded']
def st(i): return STATUS[7 if i % 100 == 7 else i % 7]
class Client:
    def __init__(s, p): s.c = http.client.HTTPConnection('127.0.0.1', p, timeout=900)
    def __call__(s, path, body):
        s.c.request('POST', path, json.dumps(body), {'content-type': 'application/json'}); r = s.c.getresponse(); t = r.read()
        if r.status != 200: raise SystemExit(f'{path} {str(body)[:120]} -> {r.status} {t[:300]}')
        return json.loads(t)
class Server:
    def __init__(s, red, d):
        global port; port += 1; s.port = port; s.d = d; t = time.perf_counter()
        s.p = subprocess.Popen([red, 'server', '--path', f'{d}/a.rdb', '--http-bind', f'127.0.0.1:{port}', '--no-auth'], stdout=open(d + '.log', 'a'), stderr=subprocess.STDOUT)
        while True:
            try: s.q('/query', {'query': 'SELECT 1'}); break
            except OSError:
                if s.p.poll() is not None: raise SystemExit(f'{red} stopped at its start: ' + open(d + '.log').read()[-1500:])
                time.sleep(0.02)
        s.ready = round(time.perf_counter() - t, 2)
    def q(s, path, body): return Client(s.port)(path, body)  # a new connection: the server closes idle ones
    def sql(s, x): return s.q('/query', {'query': x})
    def rows(s, x): return [r['values'] for r in s.sql(x)['result']['records']]
    def rss(s): return int([l for l in open(f'/proc/{s.p.pid}/status') if l.startswith('VmRSS')][0].split()[1]) // 1024
    def end(s, how=signal.SIGTERM): s.p.send_signal(how); s.p.wait()
def mb(d): return round(sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(d) for f in fs) / 1e6, 1)
def load(s, rows):
    s.sql('CREATE TABLE orders (id INT PRIMARY KEY, email TEXT, status TEXT, customer INT, note TEXT)'); s.sql('CREATE INDEX ix ON orders (status) USING BITMAP'); t = time.perf_counter()
    for a in range(0, rows, 1000): s.sql('INSERT INTO orders (id, email, status, customer, note) VALUES ' + ', '.join(f"({i}, 'user{i}@example.com', '{st(i)}', {i % 5000}, 'note {i} {'x' * 40}')" for i in range(a, a + 1000)))
    return round(rows / (time.perf_counter() - t))
def many(s, make, clients, seconds):
    times = []; failed = []; stop = time.perf_counter() + seconds
    def work(k):
        try:
            c = Client(s.port); r = random.Random(k); i = 0
            while time.perf_counter() < stop: x = make(r, k, i); t = time.perf_counter(); c('/query', {'query': x}); times.append((time.perf_counter() - t) * 1000); i += 1
        except BaseException as e: failed.append(repr(e)[:300])
    ts = [threading.Thread(target=work, args=(k,)) for k in range(clients)]; [t.start() for t in ts]; [t.join() for t in ts]; times.sort()
    if failed: raise SystemExit(f'a client stopped: {failed[0]}')
    return {'per_second': round(len(times) / seconds), 'p50': round(statistics.median(times), 2), 'p99': round(times[int(len(times) * .99)], 2), 'max': round(times[-1], 1)}
def check(s, what):
    # LIMIT-free and through another column's expression: no index of `status` can answer the first one.
    all_rows = {}
    for a in [*range(0, max(SCALE, 50000), 50000), *(m * 1000000 + b for m in (10, *range(20, 28)) for b in range(0, 200000, 50000))]:
        for r in s.rows(f'SELECT id, status FROM orders WHERE id >= {a} AND id < {a + 50000}'): all_rows.setdefault(r['status'], set()).add(r['id'])
    line = {}
    for v in STATUS + ['nothing']:
        t = time.perf_counter(); got = [r['id'] for r in s.rows(f"SELECT id FROM orders WHERE status = '{v}'")]; ms = (time.perf_counter() - t) * 1000; want = all_rows.get(v, set())
        n = list(s.rows(f"SELECT COUNT(*) AS n FROM orders WHERE status = '{v}'")[0].values())[0]
        if set(got) != want or len(got) != len(want) or n != len(want): bad.append(what); print('WRONG', what, v, 'rows', len(got), 'COUNT', n, 'expected', len(want), flush=True)
        if v == 'refunded': line['refunded_ms'] = round(ms, 1)
    line['plan'] = [r.get('op') for r in s.rows("EXPLAIN SELECT id FROM orders WHERE status = 'refunded'")][-1]; line['rows'] = sum(map(len, all_rows.values())); print('checked', what, json.dumps(line), flush=True); return line
note = lambda k, v: (result.__setitem__(k, v), print(k, json.dumps(v), flush=True), json.dump(result, open(out, 'w'), indent=1))
for rows, rounds in ((SCALE // 10, 3), (SCALE, 2)):
    for n in range(rounds):
        for name, red in ((('before', before), ('after', after)) if n % 2 == 0 else (('after', after), ('before', before))):
            d = f'w-{rows}-{name}-{n}'; os.mkdir(d); s = Server(red, d); r = {'load rows/s': load(s, rows)}; s.q('/checkpoint', {}); time.sleep(3)
            for c in (1, 8):
                r[f'INSERT {c}'] = many(s, lambda r, k, i: f"INSERT INTO orders (id, email, status, customer, note) VALUES ({(10 if c == 1 else 20 + k) * 1000000 + i}, 'n', '{st(r.randrange(rows))}', 1, 'n')", c, SECONDS)
                r[f'UPDATE of the indexed column {c}'] = many(s, lambda r, k, i: f"UPDATE orders SET status = '{STATUS[r.randrange(6)]}' WHERE id = {r.randrange(rows)}", c, SECONDS)
                r[f'UPDATE of another column {c}'] = many(s, lambda r, k, i: f"UPDATE orders SET customer = {i} WHERE id = {r.randrange(rows)}", c, SECONDS)
                r[f'DELETE {c}'] = many(s, lambda r, k, i: f"DELETE FROM orders WHERE id = {r.randrange(rows)}", c, SECONDS)
            r['checkpoint s'] = (lambda t: (s.q('/checkpoint', {}), round(time.perf_counter() - t, 2))[1])(time.perf_counter()); r['memory MB'] = s.rss(); r['folder MB'] = mb(d)
            r['check'] = check(s, f'{rows} {name}: after the writes'); s.end(signal.SIGKILL); s = Server(red, d); r['start after a kill s'] = s.ready; check(s, f'{rows} {name}: after a kill'); s.end(); shutil.rmtree(d); note(f'writes {rows} {name} {n}', r)
rows = SCALE; os.mkdir('up'); s = Server(published, 'up'); load(s, rows); s.q('/checkpoint', {}); s.end(); note('folder of the published version, MB', mb('up'))
for how in ('stopped', 'killed'):
    d = 'up-' + how; shutil.copytree('up', d); s = Server(published, d); note(f'{how}: start of the published version, s', s.ready); s.sql("UPDATE orders SET status = 'refunded' WHERE id = 0"); s.end(signal.SIGKILL if how == 'killed' else signal.SIGTERM)
    s = Server(after, d); note(f'{how}: first start of the new version, s', s.ready); note(f'{how}: MB at the start', mb(d)); check(s, f'{how}: new version, just started')
    slow = {}; stop = threading.Event()
    def writer():
        c = Client(s.port); i = 0; ts = []
        while not stop.is_set(): t = time.perf_counter(); c('/query', {'query': f"UPDATE orders SET customer = {i} WHERE id = {i % 1000}"}); ts.append((time.perf_counter() - t) * 1000); i += 1; time.sleep(0.01)
        slow['longest wait of a write ms'] = round(max(ts), 1)
    w = threading.Thread(target=writer); w.start(); time.sleep(1); t = time.perf_counter(); s.q('/checkpoint', {}); slow['checkpoint s'] = round(time.perf_counter() - t, 2); time.sleep(1); stop.set(); w.join(); note(f'{how}: first checkpoint with writes', slow)
    time.sleep(5); note(f'{how}: MB after it', mb(d)); note(f'{how}: after the checkpoint', check(s, f'{how}: new version, after the checkpoint'))
    t = time.perf_counter(); s.q('/checkpoint', {}); note(f'{how}: second checkpoint, s', round(time.perf_counter() - t, 2)); note(f'{how}: MB after the second', mb(d))
    note(f'{how}: SHOW INDEXES', [{k: r.get(k) for k in ('name', 'kind', 'method', 'entries_indexed')} for r in s.rows('SHOW INDEXES ON orders')])
    for red, who in ((published, 'back to the published version'), (after, 'forth again')):
        for i in range(300): s.sql(f"UPDATE orders SET status = '{STATUS[i % 8]}' WHERE id = {i * 37 % 5000}"); i % 3 or s.sql(f"DELETE FROM orders WHERE id = {rows // 10 + i * 11 + s.port % 97}")
        if how == 'stopped': s.q('/checkpoint', {})
        for i in range(50): s.sql(f"UPDATE orders SET status = 'late' WHERE id = {i * 41 % 5000}")
        s.end(signal.SIGKILL if how == 'killed' else signal.SIGTERM); s = Server(red, d); note(f'{how}: {who}, start s', s.ready); check(s, f'{how}: {who}')
        s.q('/checkpoint', {}); check(s, f'{how}: {who}, after a checkpoint')
    s.end(); shutil.rmtree(d)
print('WRONG ANSWERS', len(bad), bad); sys.exit(1 if bad else 0)
