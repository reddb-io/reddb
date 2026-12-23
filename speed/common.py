"""Shared parts of the four v1.62.25 speed checks. Python 3.10+, standard library only, loopback only."""
import argparse, contextlib, hashlib, http.client, json, math, os, shutil, signal, socket, statistics, subprocess, sys, tempfile, time
from pathlib import Path

CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(('RED_', 'REDDB_', 'RUST_LOG'))}
median = statistics.median


def need(ok, why):
    if not ok:
        raise SystemExit(f'STOP: {why}')


def pct(values, p):
    v = sorted(values)
    return v[max(0, math.ceil(len(v)*p)-1)] if v else None


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class Client:
    """One kept-alive HTTP connection. `ask` returns status and text, `sql` stops on any error."""
    def __init__(self, port, timeout=120, login=None):
        self.headers = {'content-type': 'application/json'}
        self.port, self.timeout, self.conn, self.used = port, timeout, None, 0
        if login:
            s, b = self.ask('/auth/login', json.dumps(dict(zip(('username', 'password'), login))))
            need(s == 200, f'login: {s} {b[:200]}')
            self.headers['authorization'] = 'Bearer '+json.loads(b)['token']

    def ask(self, path, body=None):
        if time.monotonic()-self.used > 5:              # the server may have closed a connection that nobody used
            self.close()
        while True:
            fresh = self.conn is None
            if fresh:
                self.conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=self.timeout)
                self.conn.connect()
                self.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            try:
                self.conn.request('GET' if body is None else 'POST', path, body, self.headers)
                r = self.conn.getresponse()
                answer = r.status, r.read().decode()
                self.used = time.monotonic()
                return answer
            except (http.client.RemoteDisconnected, ConnectionError):
                self.close()
                if fresh or path == '/query' and not body.startswith('{"query": "SELECT'):      # never send a write twice
                    raise

    def close(self):
        if self.conn:
            self.conn.close()
        self.conn = None

    def raw(self, text):
        return self.ask('/query', json.dumps({'query': text}))

    def sql(self, text):
        s, b = self.raw(text)
        r = json.loads(b) if b.startswith('{') else {}
        need(s == 200 and r.get('ok', True) and not r.get('error'), f'{s} {text[:90]} -> {b[:300]}')
        return r

    def rows(self, text):
        return [r['values'] for r in self.sql(text)['result']['records']]


class Server:
    def __init__(self, red, folder, env=(), flags=(), cpus=None):
        self.command = ['taskset', '-c', cpus, str(red)] if cpus and shutil.which('taskset') else [str(red)]
        self.folder, self.flags, self.env = Path(folder), flags, {**CLEAN, 'RED_BACKUP_ON_SHUTDOWN': '0', **dict(env)}
        self.folder.mkdir(parents=True, exist_ok=True)
        self.start()

    def start(self, wait=300):
        self.port = free_port()
        self.log = self.folder.parent/(self.folder.name+'.log')
        with self.log.open('ab') as log:
            self.p = subprocess.Popen([*self.command, 'server', '--path', str(self.folder/'data.rdb'), '--http-bind', f'127.0.0.1:{self.port}', '--grpc-bind',
                                       f'127.0.0.1:{free_port()}', '--wire-bind', f'127.0.0.1:{free_port()}', *self.flags], env=self.env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        end = time.monotonic()+wait
        while time.monotonic() < end:
            need(self.p.poll() is None, f'server ended with {self.p.returncode}: ' + self.log.read_text(errors='replace')[-1500:])
            with contextlib.suppress(OSError, http.client.HTTPException):
                c = Client(self.port, 5)
                c.ask('/health')
                c.close()
                return
            time.sleep(.1)
        need(False, 'server did not answer')

    def stop(self):
        self.p.terminate()
        self.p.wait(180)

    def restart(self):
        self.stop()
        self.start()

    def kill(self):
        if self.p.poll() is None:
            self.p.kill()
            self.p.wait()

    def size_mb(self):
        return round(sum(f.stat().st_size for f in self.folder.rglob('*') if f.is_file())/1e6, 1)


@contextlib.contextmanager
def server(red, work, name, env=(), cpus=None):
    folder = Path(tempfile.mkdtemp(prefix=name+'-', dir=work))
    s = None
    try:
        s = Server(red, folder/'db', env, cpus=cpus)
        yield s
        s.stop()
    finally:
        if s:
            s.kill()
        time.sleep(.3)
        shutil.rmtree(folder, ignore_errors=True)


def limit(name, got, most=None, least=None):
    """One line of the verdict. `got` None means: not measured, and that never passes."""
    ok = got is not None and (most is None or got <= most) and (least is None or got >= least)
    show = lambda x: x if not isinstance(x, float) else float(f'{x:.4g}')
    return dict(ok=ok, name=name, got=show(got), limit=f'<= {show(most)}' if most is not None else f'>= {show(least)}')


def main(doc, measure, judge, versions=('v23',), extra=lambda ap: None, rounds=2):
    """Runs every version in turn (a b c, c b a, ...), saves all numbers, then compares the fix with the limits."""
    ap = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawDescriptionHelpFormatter)
    for v in versions:
        ap.add_argument('--'+v, required=True, type=Path)
    ap.add_argument('--fix', type=Path, help='without it, only the published versions are measured')
    ap.add_argument('--rounds', type=int, default=rounds)
    ap.add_argument('--work', type=Path, default=Path(tempfile.gettempdir()))
    ap.add_argument('--out', type=Path, required=True)
    extra(ap)
    o = ap.parse_args()
    reds = {v: getattr(o, v).resolve() for v in versions} | ({'fix': o.fix.resolve()} if o.fix else {})
    need(not o.out.exists(), f'{o.out} exists')
    o.work.mkdir(parents=True, exist_ok=True)
    result = dict(check=Path(sys.argv[0]).stem, options={k: str(v) for k, v in vars(o).items()}, cpus=os.cpu_count(), utc=time.strftime('%F %T', time.gmtime()),
                  programs={v: dict(sha256=hashlib.sha256(r.read_bytes()).hexdigest(), says=subprocess.run([r, '--version'], capture_output=True, text=True, env=CLEAN).stdout.strip()) for v, r in reds.items()}, runs=[])
    print(json.dumps(result['programs'], indent=1), flush=True)
    order = [v for i in range(o.rounds) for v in (list(reds) if i % 2 == 0 else list(reds)[::-1]) if v in measured(o, reds)]
    try:
        for v in order:
            t = time.monotonic()
            r = dict(version=v, **measure(reds, v, o))
            result['runs'].append(dict(r, minutes=round((time.monotonic()-t)/60, 1)))
            print(json.dumps(result['runs'][-1]), flush=True)
        by = {v: [r for r in result['runs'] if r['version'] == v] for v in measured(o, reds)}
        wrong = [f"{r['version']}: {w}" for r in result['runs'] for w in r['wrong']]
        lines = judge(by) if o.fix else []
        result.update(wrong_answers=wrong, limits=lines, verdict='BASE ONLY' if not o.fix else 'PASS' if all(x['ok'] for x in lines) and not any(w.startswith('fix') for w in wrong) else 'FAIL')
    finally:
        o.out.write_text(json.dumps(result, indent=1))
    for x in lines:
        print('  ok  ' if x['ok'] else ' FAIL ', x['name'], x['got'], x['limit'])
    print('WRONG ANSWERS', wrong or 'none')
    print('VERDICT', result['verdict'], flush=True)
    sys.exit(result['verdict'] == 'FAIL')


def measured(o, reds):
    return [v for v in reds if v not in getattr(o, 'only_makes', ())]
