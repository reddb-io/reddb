"""Writer lease: which confirmed rows are there at the first start with NEW, after OLD stopped normally or was killed? Folder store, loopback, made-up data.
python -u upgrade.py OLD NEW [port]"""
import json, os, pathlib, shutil, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request
OLD, NEW = sys.argv[1:3]; P = int(sys.argv[3]) if len(sys.argv) > 3 else 16210; U = f'http://127.0.0.1:{P}'; W = 'pw-made-up-1'; WIN = os.name == 'nt'
ENV = {k: v for k, v in os.environ.items() if not k.upper().startswith(('RED_', 'REDDB_'))}; p = tok = None
def http(path, body=None):
    r = urllib.request.Request(U + path, None if body is None else json.dumps(body).encode(), {'content-type': 'application/json'} | ({'authorization': 'Bearer ' + tok} if tok else {}))
    try: a = urllib.request.urlopen(r, timeout=60); return a.status, a.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
def q(s, must=True):
    st, b = http('/query', {'query': s})
    if st != 200:
        if must: raise RuntimeError((s, b[:160]))
        return b[:160]
    return [x['values'] for x in json.loads(b)['result'].get('records', [])]
def ids(): r = q('SELECT id FROM t ORDER BY id', False); return [x['id'] for x in r] if isinstance(r, list) else r
def start(exe, root, data, preset, vault):
    global p, tok
    tok = None; s = socket.socket(); assert s.connect_ex(('127.0.0.1', P)), 'port in use'; s.close(); (root / 'tmp').mkdir(exist_ok=True); log = root / 'log.txt'; f = open(log, 'ab'); at = log.stat().st_size
    disk = '/' + (root / 'disk').as_posix()[3:] if WIN else str(root / 'disk')
    e = ENV | {'RED_BACKEND': 'fs', 'RED_FS_PATH': disk, 'REDDB_LOCAL_BACKEND_ROOT': '/', 'RED_AUTO_RESTORE': 'true', 'TEMP': str(root / 'tmp'), 'TMP': str(root / 'tmp'), 'TMPDIR': str(root / 'tmp'), 'RED_LEASE_REQUIRED': 'true', 'RED_LEASE_TTL_SECS': '5', 'RED_LEASE_PREFIX': disk + '/leases/'} | ({'REDDB_CERTIFICATE': root.cert} if vault else {})
    p = subprocess.Popen([exe, 'server', '--path', str(data / 'data.rdb'), *(['--storage-preset', preset] if preset else []), '--http', '--http-bind', f'127.0.0.1:{P}', *(['--vault'] if vault else [])], cwd=root, env=e, stdout=f, stderr=f, stdin=subprocess.DEVNULL)
    for _ in range(200):
        if p.poll() is not None: raise RuntimeError('NOT UP: ' + log.read_bytes()[at:].decode('utf-8', 'replace').strip()[-400:])
        try: urllib.request.urlopen(U + '/health/live', timeout=2); break
        except urllib.error.HTTPError: break
        except Exception: time.sleep(.2)
    if vault: tok = json.loads(http('/auth/login', {'username': 'admin', 'password': W})[1]).get('token')
def end(how):
    global p
    if not p: return ''
    code = None
    if how == 'normal stop':
        st, b = http('/admin/shutdown', {}); code = f'answer {st}'
        try: code += f', exit {p.wait(8)}'
        except subprocess.TimeoutExpired: code += ', still running, killed'; p.kill(); p.wait()
    elif how == 'SIGTERM': p.terminate(); code = p.wait(60)
    else: p.kill(); p.wait()
    p = None; time.sleep(6); return code
class Root(type(pathlib.Path())): cert = None
bad = 0
for exe in (OLD, NEW): print(subprocess.run([exe, 'version'], capture_output=True, text=True).stdout.strip(), exe)
for preset, vault in (('', 0), ('embedded', 0), ('serverless', 0), ('', 1), ('embedded', 1), ('serverless', 1)):
    for how in ('normal stop', 'kill') if WIN else ('normal stop', 'SIGTERM', 'kill'):
        for folder in ('same folder', 'empty folder'):
            root = Root(tempfile.mkdtemp(prefix='lease-up.')); [(root / x).mkdir() for x in ('data', 'empty', 'disk')]; label = f"preset {preset or 'none'}, vault {'yes' if vault else 'no'} | {how} | {folder}"
            try:
                if vault: b = subprocess.run([OLD, 'bootstrap', '--path', str(root / 'data' / 'data.rdb'), '--vault', '--username', 'admin', '--password-stdin', '--print-certificate', '--json'], input=W, capture_output=True, text=True, env=ENV, cwd=root); root.cert = json.loads(b.stdout[b.stdout.index('{'):])['certificate']
                start(OLD, root, root / 'data', preset, vault); q('CREATE TABLE t (id INTEGER)'); q('INSERT INTO t (id) VALUES (1)'); http('/checkpoint', {}); q('INSERT INTO t (id) VALUES (2)'); code = end(how)
                start(NEW, root, root / ('data' if folder[0] == 's' else 'empty'), preset, vault); r = ids(); aside = [x.name for x in (root / 'data').iterdir() if 'set-aside' in x.name]
                q('INSERT INTO t (id) VALUES (3)', False); end('kill'); start(NEW, root, root / ('data' if folder[0] == 's' else 'empty'), preset, vault); r2 = ids()
                good = r == [1, 2]; bad += how != 'kill' and not good
                print('all rows  ' if good else 'ROWS MISSING' if isinstance(r, list) else 'FAILED', '|', label, '| end:', code, '| rows', r, '| set aside', len(aside), '| row 3, kill, start:', r2, flush=True)
            except Exception as e: bad += 1; print('ERROR |', label, repr(e)[:500], flush=True)
            finally:
                if p: p.kill(); p.wait(); p = None
                shutil.rmtree(root, ignore_errors=True)
print('rows missing after a normal stop, or errors:', bad); sys.exit(bool(bad))
