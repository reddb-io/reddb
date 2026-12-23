# python count.py OUT.json NAME=RED...   COUNT(*) with a condition: 100,000 and 1,000,000 rows, 1 and 8 clients, answers compared.
import http.client, json, os, random, statistics, subprocess, sys, threading, time
out = sys.argv[1]; programs = [a.split('=', 1) for a in sys.argv[2:]]; result = {}
STATUS = ['paid', 'open', 'sent', 'done', 'late', 'held', 'void', 'refunded']; port = 18800
SIZES = [int(x) for x in os.environ.get('ROWS', '100000,1000000').split(',')]; SECONDS = float(os.environ.get('SECONDS', '4'))
def rss(pid):
    try: return int([l for l in open(f'/proc/{pid}/status') if l.startswith('VmRSS')][0].split()[1]) // 1024
    except OSError: return 0
class Client:
    def __init__(s): s.c = http.client.HTTPConnection('127.0.0.1', port, timeout=600)
    def __call__(s, path, body):
        s.c.request('POST', path, json.dumps(body), {'content-type': 'application/json'}); r = s.c.getresponse(); t = r.read()
        if r.status != 200: raise SystemExit(f'{path} {str(body)[:120]} -> {r.status} {t[:300]}')
        return json.loads(t)
def answer(j): return sorted(json.dumps(sorted(map(str, r['values'].values()))) for r in j['result']['records'])
for rows in SIZES:
    n = rows; answers = {}
    queries = {
      '= 14% of the rows': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE status = '{STATUS[r.randrange(6)]}'",
      '= 1% of the rows': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE status = 'refunded'",
      'range, 5%': lambda r: (lambda a: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE created BETWEEN {a} AND {a + n // 20 - 1}")(r.randrange(n - n // 20)),
      'IN, 20 numbers': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE customer IN ({', '.join(str(r.randrange(5000)) for _ in range(20))})",
      'indexed = 14%': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE istatus = '{STATUS[r.randrange(6)]}'",
      'indexed = 1%': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE istatus = 'refunded'",
      'indexed = 0.02%': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE icustomer = {r.randrange(5000)}",
      'two columns': lambda r: f"SELECT COUNT(*) AS n{r.randrange(10**9)} FROM orders WHERE status = '{STATUS[r.randrange(6)]}' AND customer < {r.randrange(1000, 5000)}",
      'GROUP BY status': lambda r: f"SELECT status, COUNT(*) AS n{r.randrange(10**9)} FROM orders GROUP BY status",
      'one row by key': lambda r: f"SELECT id, email FROM orders WHERE id = {r.randrange(n)}",
    }
    everything = queries
    if os.environ.get('ONLY'): queries = {l + (f' ({i})' if i else ''): queries[l] for i, l in enumerate(os.environ['ONLY'].split('|'))}
    for name, red in programs:
        port += 1; d = f'cnt-{rows}-{name}'; subprocess.run(['rm', '-rf', d]); os.mkdir(d)
        p = subprocess.Popen([red, 'server', '--path', f'{d}/a.rdb', '--http-bind', f'127.0.0.1:{port}', '--no-auth'], stdout=open(d + '.log', 'w'), stderr=subprocess.STDOUT)
        for _ in range(200):
            try: q = lambda path, body: Client()(path, body); q('/query', {'query': 'SELECT 1'}); break
            except OSError: time.sleep(0.1)
        sql = lambda s: q('/query', {'query': s})
        sql('CREATE TABLE orders (id INT PRIMARY KEY, email TEXT, status TEXT, created INT, customer INT, istatus TEXT, icustomer INT, note TEXT)')
        sql('CREATE INDEX i1 ON orders (istatus) USING HASH'); sql('CREATE INDEX i2 ON orders (icustomer)')
        for a in range(0, rows, 1000):
            v = []
            for i in range(a, a + 1000):
                s = STATUS[7 if i % 100 == 7 else i % 7]; v.append(f"({i}, 'user{i}@example.com', '{s}', {(i * 7919) % rows}, {i % 5000}, '{s}', {i % 5000}, 'note {i} {'x' * 40}')")
            sql('INSERT INTO orders (id, email, status, created, customer, istatus, icustomer, note) VALUES ' + ', '.join(v))
        q('/checkpoint', {}); time.sleep(3)
        res = result.setdefault(f'{rows}', {}).setdefault(name, {'rss_start': rss(p.pid)})
        for label, make in queries.items():
            r = random.Random(5); first = []
            for i in range(12):
                s = make(r); t = time.perf_counter(); j = sql(s); first.append((time.perf_counter() - t) * 1000)
                if answers.setdefault((label, i), answer(j)) != answer(j): print('DIFFERENT', rows, name, s, answers[(label, i)][:2], answer(j)[:2]); result['different'] = True
            line = {'first': round(first[0], 2), 'second': round(first[1], 2)}
            for clients in (1, 8):
                times = []; stop = time.perf_counter() + SECONDS
                def work(k):
                    c = Client(); r = random.Random(100 + k)
                    while time.perf_counter() < stop: s = make(r); t = time.perf_counter(); c('/query', {'query': s}); times.append((time.perf_counter() - t) * 1000)
                ts = [threading.Thread(target=work, args=(k,)) for k in range(clients)]; [t.start() for t in ts]; [t.join() for t in ts]
                times.sort(); line[f'c{clients}'] = {'per_second': round(len(times) / SECONDS, 1), 'p50': round(statistics.median(times), 2), 'p95': round(times[int(len(times) * .95)], 2)}
            line['rss'] = rss(p.pid); res[label] = line
            print(rows, name, label, json.dumps(line), flush=True)
        # Writes beside the counts: every count needs the changed rows.
        times = []; r = random.Random(9)
        for i in range(60):
            sql(f"UPDATE orders SET status = 'open' WHERE id = {r.randrange(rows)}"); s = everything['= 14% of the rows'](r); t = time.perf_counter(); j = sql(s); times.append((time.perf_counter() - t) * 1000)
            if answers.setdefault(('write', i), answer(j)) != answer(j): print('DIFFERENT', rows, name, s, answer(j)); result['different'] = True
        res['= 14% after each UPDATE'] = {'p50': round(statistics.median(times), 2), 'p95': round(sorted(times)[-3], 2)}; print(rows, name, 'after each UPDATE', res['= 14% after each UPDATE'], flush=True)
        q('/checkpoint', {}); t = time.perf_counter(); sql("SELECT COUNT(*) AS nlast FROM orders WHERE status = 'paid'"); res['first count after a checkpoint'] = round((time.perf_counter() - t) * 1000, 2); print(rows, name, 'first count after a checkpoint', res['first count after a checkpoint'], flush=True)
        p.kill(); p.wait(); subprocess.run(['rm', '-rf', d]); json.dump(result, open(out, 'w'), indent=1)
sys.exit(1 if result.get('different') else 0)
