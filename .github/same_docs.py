"""Do two versions answer queries about documents with the same bytes?   python3 -I same_docs.py <red old> <red new> [red that writes the folder]
Made-up data, loopback, login on. States: in memory, after a checkpoint, after a restart, with indexes. As the administrator, a user with a hidden column and a user with a mask."""
import json, os, pathlib, random, re, secrets, shutil, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request
OLD, NEW = sys.argv[1:3]; LOADER = sys.argv[3] if len(sys.argv) > 3 else OLD; TOP = pathlib.Path(tempfile.mkdtemp(prefix='same-', dir=os.environ.get('TMPDIR'))); PW = 'Aa1-' + secrets.token_urlsafe(12)
class Server:
    def __init__(self, red, d): self.red, self.d = red, d; self.tok = {}; self.start()
    def start(self):
        ports = []
        for _ in range(3): s = socket.socket(); s.bind(('127.0.0.1', 0)); ports.append(s.getsockname()[1]); s.close()
        self.port = ports[0]; env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))} | {'REDDB_USERNAME': 'root', 'REDDB_PASSWORD': PW}; cert = self.d.parent / 'cert.pem'
        if cert.exists(): env['REDDB_CERTIFICATE'] = cert.read_text().strip()
        self.log = open(self.d.parent / 'log', 'a')
        self.p = subprocess.Popen([self.red, 'server', '--auth', '--require-auth', '--vault', '--bootstrap-preset', 'production', '--path', str(self.d / 'd.rdb'), '--http-bind', f'127.0.0.1:{ports[0]}', '--grpc-bind', f'127.0.0.1:{ports[1]}', '--wire-bind', f'127.0.0.1:{ports[2]}'] + ([] if cert.exists() else ['--bootstrap-cert-out', str(cert)]), env=env, stdout=self.log, stderr=self.log)
        for _ in range(200):
            time.sleep(.2); r = self.http('/auth/login', {'username': 'root', 'password': PW}, raw=False)
            if r.get('token'): self.tok['root'] = r['token']; return
            assert self.p.poll() is None, open(self.d.parent / 'log').read()[-900:]
        raise SystemExit('no login: ' + str(r) + open(self.d.parent / 'log').read()[-900:])
    def http(self, path, body, who=None, method='POST', raw=True):
        r = urllib.request.Request(f'http://127.0.0.1:{self.port}{path}', json.dumps(body).encode(), {'content-type': 'application/json', **({'authorization': 'Bearer ' + self.tok[who]} if who else {})}, method=method)
        try: b = urllib.request.urlopen(r, timeout=120).read().decode()
        except urllib.error.HTTPError as e: b = e.read().decode()
        except OSError as e: b = json.dumps({'error': str(e)})
        return b if raw else json.loads(b)
    def q(self, sql, who='root'): return self.http('/query', {'query': sql}, who)
    def must(self, sql): r = self.q(sql); assert json.loads(r).get('ok'), (sql[:200], r[:400])
    def stop(self, hard=False): (self.p.kill if hard or os.name == 'nt' else self.p.terminate)(); self.p.wait(120); self.log.close()
rnd = random.Random(725)
OLDER = os.environ.get('NO_CREATED_AT')  # v1.52.0 and older refuse these three names inside a document
def doc(i):
    d = {'id': i, 'score': i % 97, 'amount': [1.5, 2.0, -0.25, 1e300][i % 4], 'big': 2 ** 62 + i, 'ok': i % 3 == 0, 'none': None, 'region': 'us-%d' % (i % 7), 'nested': {'a': {'b': i, 'c': [1, {'d': 'x%d' % i}]}, 'z': 'Zürich', 'k': None}, 'tags': ['a', i, None, {'t': 1.0}], 'text': '{"not": "an object"}', 'long': 'N' * 200 + str(i)}
    if i % 5 == 0: del d['region']
    if i % 7 == 0: d['body'] = 'own body %d' % i
    if i % 11 == 0: d['a.b'] = i; d['my-key'] = 'dash'; d['Größe'] = i / 4
    if i % 13 == 0: d.update({} if OLDER else {'kind': 'own kind', 'tenant': 'own tenant', 'created_at': 5})
    if i % 17 == 0: d['score'] = str(d['score'])
    if i % 19 == 0: d = {'id': i}
    items = list(d.items()); rnd.shuffle(items); return dict(items)
W = ['', ' WHERE score >= 10 AND score < 14', ' WHERE score = 5', " WHERE region = 'us-3'", " WHERE region = 'us-3' AND score < 50", ' WHERE d.nested.a.b < 40', " WHERE nested.z = 'Zürich' AND score = 6", ' WHERE region IS NULL', ' WHERE id IN (7, 11, 13, 17, 19, 77)', ' WHERE id = 143', " WHERE long LIKE '%12'", ' WHERE NOT (score > 3)', ' WHERE score < 3 OR id = 700']
S = ['*', 'body', 'id', 'id, score', 'score, region, amount', 'id, body', 'nested', 'd.nested.a', 'd.nested.a.b', 'nested.a.b, id', 'tags', 'id, tags, nested', 'missing', 'id, missing', 'rid, id', 'kind, tenant, created_at IS NULL AS x', 'id AS n, score AS s', 'score + 1 AS n', 'UPPER(region) AS u, id', '"a.b", id', '"my-key", id', '"Größe"', 'id, "body"', 'BODY, id', 'big, ok, none, amount', "JSON_EXTRACT(nested, '$.a.b') AS j", 'CASE WHEN score > 5 THEN region ELSE long END AS c', 'token, id', 'long, text']
A = ['COUNT(*) AS n', 'COUNT(region) AS n', 'SUM(score) AS n', 'MIN(amount) AS lo, MAX(amount) AS hi', 'AVG(id) AS n', 'COUNT(DISTINCT region) AS n', 'MAX(region) AS n', 'COUNT(nested) AS n', 'COUNT(token) AS n', 'MIN(token) AS n', 'MAX(d.nested.a.b) AS n', 'SUM(CASE WHEN ok THEN 1 ELSE 0 END) AS n', 'COUNT(body) AS n', 'COUNT(*) FILTER (WHERE score < 4) AS n']
Q = [f'SELECT {s} FROM d{w}' for s in S for w in W] + [f'SELECT {a} FROM d{w}' for a in A for w in W] + [f'SELECT region, {a} FROM d{w} GROUP BY region ORDER BY region' for a in A for w in W[:5]] + [f'SELECT {s} FROM d{w} ORDER BY {o} LIMIT 9 OFFSET 2' for s in ('*', 'id', 'id, score', 'body', 'id AS n') for w in W[:4] for o in ('id', 'score DESC, id', 'd.nested.a.b', 'UPPER(region), id', 'id * -1', 'big DESC')] \
  + ['SELECT DISTINCT region FROM d ORDER BY region', 'SELECT d.id, e.id AS other FROM d JOIN e ON d.score = e.score WHERE d.id < 30 ORDER BY d.id, e.id', 'SELECT id FROM d WHERE id IN (SELECT id FROM e) ORDER BY id', 'SELECT x.id, x.score FROM (SELECT id, score FROM d WHERE score < 3) x ORDER BY x.id', 'WITH w AS (SELECT * FROM d WHERE score = 4) SELECT id, region FROM w ORDER BY id', 'SELECT score, token FROM d WHERE token IS NOT NULL ORDER BY id', 'SELECT token, COUNT(*) AS n FROM d GROUP BY token', 'SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM d WHERE score = 9', 'SELECT id FROM d WHERE EXISTS (SELECT 1 FROM e WHERE e.id = d.id) ORDER BY id'] + ['SELECT ' + s + ' FROM e ORDER BY id' for s in ('*', 'id', 'body, id')] + ['SELECT COUNT(*) AS n FROM e WHERE score < 20', 'SELECT id, score FROM e WHERE score < 20']
Q += [x.replace('FROM d', 'FROM p').replace('d.nested', 'p.nested') for x in Q if ' FROM d' in x and 'JOIN' not in x and 'WHERE e.id' not in x][::3]
if os.environ.get('EVERY'): Q = Q[::int(os.environ['EVERY'])]
# These differ between two servers with the same data: times, and names of the statement.
LAST = [0]
rid = lambda m: m[0] if int(m[1]) <= LAST[0] else '"rid":LATER'
clean = lambda s: re.sub(r'"rid":(\d+)', rid, re.sub(r'"(?:bookmark|execution_time_us|exec_time_us|elapsed_us|duration_us|query_id|incident_id)":\s*("[^"]*"|\d+)', '', re.sub(r'\b1[6-9]\d{8}(\d{3}|\d{9})?\b', 'TIME', re.sub(r'rbm1\.[\w.]+', 'BM', s))))
servers = []
try:
    (TOP / 'made').mkdir(); a = Server(LOADER, TOP / 'made'); kinds = []
    for t, n in (('d', 1500), ('e', 40)):
        a.must('CREATE DOCUMENT ' + t)
        for i in range(1, n + 1, 50): a.must(f'INSERT INTO {t} DOCUMENT VALUES ' + ','.join('(' + json.dumps(doc(k), ensure_ascii=False).replace("'", "''") + ')' for k in range(i, min(i + 50, n + 1))))
    a.must('CREATE DOCUMENT p')
    for text in ('true', 'false', 'true'):  # false: stored as JSON text
        a.must('SET CONFIG storage.binary_document_body = ' + text)
        if text == 'false': a.must('INSERT INTO d DOCUMENT VALUES ' + ','.join('(' + json.dumps(doc(k), ensure_ascii=False).replace("'", "''") + ')' for k in range(5001, 5061)))
        a.must('INSERT INTO p DOCUMENT VALUES ' + ','.join('(' + json.dumps(doc(k), ensure_ascii=False).replace("'", "''") + ')' for k in range(1, 150)))
    for x in ("CREATE POLICY some ON p USING (score < 50 AND region <> 'us-1')", 'ALTER TABLE p ENABLE ROW LEVEL SECURITY', "UPDATE d SET body = 'no object' WHERE id = 16"): kinds.append((x[:30], json.loads(a.q(x)).get('ok') or a.q(x)[:160]))
    for x in ("INSERT INTO d (id, score, token) VALUES (9001, 12, SECRET('hidden value'))", "UPDATE d SET token = SECRET('hidden value') WHERE id = 12", "UPDATE d SET token = 'open' WHERE id = 13", 'UPDATE d SET score = 12 WHERE id = 14', 'DELETE FROM d WHERE id = 15'): kinds.append((x.split(' ')[0], json.loads(a.q(x)).get('ok') or a.q(x)[:160]))
    print('written:', kinds); time.sleep(1); a.stop(); size = 0
    for name, red in (('old', OLD), ('new', NEW)): shutil.copytree(TOP / 'made', TOP / name / 'data'); [shutil.copy(TOP / 'cert.pem', TOP / name / 'cert.pem')]; servers.append(Server(red, TOP / name / 'data'))
    LAST[0] = json.loads(servers[0].q('SELECT rid FROM d ORDER BY rid DESC LIMIT 1'))['result']['records'][0]['values']['rid']; print('last rid of the shared folder', LAST[0])
    for s in servers:
        for user, rule in (('part', {'effect': 'deny', 'actions': ['select'], 'resources': ['column:d.region']}), ('whole', {'effect': 'deny', 'actions': ['select'], 'resources': ['column:d.body']})):
            s.http('/auth/users', {'username': user, 'password': PW, 'role': 'write'}, 'root'); s.http(f'/admin/policies/{user}', {'id': user, 'version': 1, 'statements': [{'effect': 'allow', 'actions': ['*'], 'resources': ['*']}, rule]}, 'root', 'PUT'); s.http(f'/admin/users/{user}/policies/{user}', {}, 'root', 'PUT')
    total = bad = 0; seen = {}
    for state in ('opened', 'changed in memory', 'after a checkpoint', 'after a restart', 'with indexes'):
        if state == 'changed in memory': rows = [json.dumps({'id': k, 'score': 12, 'region': 'us-3', 'nested': {'a': {'b': 3}}}) for k in (3001, 3002)]; [s.must(x) for s in servers for x in ('INSERT INTO d DOCUMENT VALUES ' + ','.join(f'({r})' for r in rows), 'UPDATE d SET amount = 7 WHERE id = 21')]
        if state == 'after a checkpoint': [s.http('/checkpoint', {}, 'root') for s in servers]
        if state == 'after a restart': [(s.stop(), s.start()) for s in servers]
        if state == 'with indexes': [s.must(x) for s in servers for x in ('CREATE INDEX d_score ON d (score) USING BTREE', 'CREATE INDEX d_id ON d (id) USING HASH', 'CREATE INDEX d_region ON d (region) USING BTREE')]; [s.http('/checkpoint', {}, 'root') for s in servers]
        for who in ('root', 'part', 'whole'):
            for s in servers: s.tok[who] = s.http('/auth/login', {'username': who, 'password': PW}, raw=False).get('token', '')
            n = wrong = errors = 0
            for sql in Q:
                x, y = (clean(s.q(sql, who)) for s in servers); n += 1; errors += '"ok":true' not in x.replace(' ', '')
                if x != y and 'GROUP BY' in sql and 'ORDER BY' not in sql and sorted(x) == sorted(y): continue  # groups have no order
                if x != y: wrong += 1; at = next((i for i, (p, r) in enumerate(zip(x, y)) if p != r), min(len(x), len(y))); print(f'  DIFFERENT {who}: {sql}\n    old ...{x[max(0, at - 90):at + 160]}\n    new ...{y[max(0, at - 90):at + 160]}') if wrong <= 6 else None
            total += n; bad += wrong; print(f'{state:<20} {who:<6} {n} queries, {errors} refused by both or one, {wrong} different', flush=True)
    print('PASS' if not bad else 'FAIL', total, 'answers compared,', bad, 'different')
finally:
    for s in servers: s.p.kill()
    try: a.p.kill()
    except NameError: pass
    time.sleep(1); shutil.rmtree(TOP, ignore_errors=True)
sys.exit(bool(bad))
