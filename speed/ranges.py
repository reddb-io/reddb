"""Range reads on an indexed column, in a folder made by an older release (--old), with updated and deleted rows.

The old release makes the folder once. Every version then opens its own copy. The right rows are calculated here, not taken from a server.
"""
import json, random, shutil, tempfile, time
from pathlib import Path
from common import Client, Server, limit, main, median, need

MOVED, DEAD = (1000, 3000), 5000
START, WIDTH = 330_439_855_627, 500_000_000
COLUMNS = 'id INTEGER PRIMARY KEY, org TEXT, status TEXT, amount BIGINT, made_at TEXT, payload TEXT'
amount = lambda i: i*2_654_435_761 % 10**12
made = {}
# The folder has a login. Throwaway password, loopback only.
ROOT = ('root', 'local-test-only-1')
FLAGS = ('--vault', '--bootstrap-preset', 'production', '--bootstrap-admin', ROOT[0], '--bootstrap-admin-password', ROOT[1])
LOGIN = {'REDDB_VAULT': 'true', 'REDDB_REQUIRE_AUTH': 'true', 'REDDB_VAULT_PASSPHRASE': 'local-test-passphrase'}


def old_folder(red, o):
    """400,000 rows, three indexes, 2,000 updated and 20,000 deleted rows."""
    if 'folder' in made:
        return made['folder']
    top = Path(tempfile.mkdtemp(prefix='ranges-old-', dir=o.work))
    s, rnd, t = Server(red, top/'db', LOGIN, FLAGS), random.Random(5), time.monotonic()
    try:
        c = Client(s.port, 600, ROOT)
        c.sql(f'CREATE TABLE big ({COLUMNS})')
        for a in range(0, o.rows, 500):
            if a == o.rows//1000*500:                   # half of the rows are older than the indexes
                for sql in ('CREATE INDEX big_org ON big (org) USING HASH', 'CREATE INDEX big_amount ON big (amount) USING BTREE', 'CREATE INDEX big_at ON big (made_at) USING BTREE'):
                    c.sql(sql)
            c.sql('INSERT INTO big (id, org, status, amount, made_at, payload) VALUES ' + ', '.join(
                f"({i}, 'org_{i % 500}', 'open', {amount(i)}, '2026-12-{i % 28+1:02d}', '{'%030x' % rnd.getrandbits(120)*10}')" for i in range(a, min(a+500, o.rows))))
        c.sql(f"UPDATE big SET status = 'moved', amount = 5 WHERE id >= {MOVED[0]} AND id < {MOVED[1]}")
        c.sql(f'DELETE FROM big WHERE id >= {DEAD} AND id < {DEAD+o.rows//20}')
        s.stop()
    finally:
        s.kill()
    print('old folder made in', round(time.monotonic()-t), 's', flush=True)
    made['folder'] = top/'db'
    return made['folder']


def alive(rows):
    return {i: 5 if MOVED[0] <= i < MOVED[1] else amount(i) for i in range(rows) if not DEAD <= i < DEAD+rows//20}


def ask(c, sql):
    """Seconds, status, and the ids. Any status is a result here, not an error of this script."""
    t = time.monotonic()
    s, b = c.raw(sql)
    t = time.monotonic()-t
    return t, s, sorted(r['values']['id'] for r in json.loads(b)['result']['records']) if s == 200 else None


def measure(reds, v, o):
    source, truth = old_folder(reds['old'], o), alive(o.rows)
    top = Path(tempfile.mkdtemp(prefix='ranges-', dir=o.work))
    shutil.copytree(source, top/'db')
    s, wrong, took = None, [], {'range': [], 'between': [], 'reversed': [], 'one value': []}
    try:
        t = time.monotonic()
        s = Server(reds[v], top/'db', {**LOGIN, 'REDDB_RUNTIME_RESULT_CACHE_ENABLED': 'false'})
        opened = time.monotonic()-t
        c = Client(s.port, 200, ROOT)
        n = c.rows('SELECT COUNT(*) AS n FROM big')[0]['n']
        if n != len(truth):
            wrong.append(f'{n} rows instead of {len(truth)}')
        for k in range(o.ranges):
            lo = START+k*60_000_000_000
            hi = lo+WIDTH
            right = sorted(i for i, a in truth.items() if lo <= a < hi)
            need(len(right) > 50, 'range too small to mean anything')
            some = right[len(right)//2]
            for name, where, want in (('range', f'amount >= {lo} AND amount < {hi}', right), ('between', f'amount BETWEEN {lo} AND {hi} AND amount < {hi}', right),
                                      ('reversed', f'amount < {hi} AND amount >= {lo}', right), ('one value', f'amount = {truth[some]}', [some])):
                sec, status, ids = ask(c, f'SELECT id FROM big WHERE {where}')
                took[name].append(round(sec, 4))
                if status == 200 and ids != want:
                    wrong.append(f'{name} {k}: {len(ids)} ids instead of {len(want)}')
                elif status != 200:
                    wrong.append(f'{name} {k}: status {status} after {sec:.0f} s')
        lo = START-40_000_000_000                       # writes last: they change what is in the index
        hi = lo+WIDTH
        hit = [i for i, a in truth.items() if lo <= a < hi]
        writes = {}
        for name, sql in (('UPDATE', f"UPDATE big SET status = 'range' WHERE amount >= {lo} AND amount < {hi}"), ('DELETE', f'DELETE FROM big WHERE amount >= {lo} AND amount < {hi}')):
            t = time.monotonic()
            status, b = c.raw(sql)
            writes[name] = round(time.monotonic()-t, 3)
            done = c.rows("SELECT COUNT(*) AS n FROM big WHERE status = 'range'")[0]['n'] if name == 'UPDATE' else n-c.rows('SELECT COUNT(*) AS n FROM big')[0]['n']
            if status != 200 or done != len(hit):
                wrong.append(f'{name}: status {status}, {done} rows instead of {len(hit)}')
        c.close()
        s.stop()
    finally:
        if s:
            s.kill()
        time.sleep(.3)
        shutil.rmtree(top, ignore_errors=True)
    return dict(opened_s=round(opened, 1), seconds={k: dict(median=median(x), longest=max(x), all=x) for k, x in took.items()}, writes_s=writes, wrong=wrong)


def judge(by):
    f = by['fix']
    worst = lambda get: max(get(r) for r in f)
    return [limit(f'{name}, longest, seconds', worst(lambda r: r['seconds'][name]['longest']), most=1) for name in ('range', 'reversed', 'between')] + [
        limit('range, median against BETWEEN', worst(lambda r: r['seconds']['range']['median']/r['seconds']['between']['median']), most=2),
        limit('BETWEEN, median against v1.62.23', median(r['seconds']['between']['median'] for r in f)/median(r['seconds']['between']['median'] for r in by['v23']), most=1.2),
        limit('UPDATE over a range, seconds', worst(lambda r: r['writes_s']['UPDATE']), most=2), limit('DELETE over a range, seconds', worst(lambda r: r['writes_s']['DELETE']), most=2)]


def extra(ap):
    ap.add_argument('--rows', type=int, default=400_000)
    ap.add_argument('--ranges', type=int, default=3)
    ap.set_defaults(only_makes=('old',))


if __name__ == '__main__':
    try:
        main(__doc__, measure, judge, versions=('old', 'v23'), extra=extra)
    finally:
        if made:
            shutil.rmtree(made['folder'].parent, ignore_errors=True)
