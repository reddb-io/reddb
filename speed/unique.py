"""Inserts into a table with a UNIQUE column, once the rows are on disk. Always a NEW standalone database: an upgraded one never shows it.

Two databases, one after the other: `ref` has a HASH index that does the same job and is fast on v1.62.23, `slow` has the UNIQUE column.
A version that needs more than STOP_S for one batch stops after SLOW_BATCHES of them, so v1.62.23 ends early.
"""
import time
from common import Client, limit, main, median, pct, server

BATCH, STOP_S, SLOW_BATCHES, SINGLE = 500, 3, 4, 200


def load(c, table, rows):
    took, slow = [], 0
    for a in range(0, rows, BATCH):
        t = time.monotonic()
        c.sql(f"INSERT INTO {table} (email, name, outside_id) VALUES " + ', '.join(f"('u{i}@x', 'u{i}', 'e{i}')" for i in range(a, a+BATCH)))
        took.append(time.monotonic()-t)
        slow += took[-1] > STOP_S
        if slow == SLOW_BATCHES:
            break
    return took


def singles(c, table, first):
    took = []
    for i in range(first, first+SINGLE):
        t = time.monotonic()
        c.sql(f"INSERT INTO {table} (email, name, outside_id) VALUES ('u{i}@x', 'u{i}', 'e{i}')")
        took.append((time.monotonic()-t)*1000)
        if sum(took) > 60_000:
            break
    return took


def refused(c, email):
    s, b = c.raw(f"INSERT INTO slow (email, name, outside_id) VALUES ('new-{email}', 'x', 'x'), ('{email}', 'x', 'x')")
    left = c.rows(f"SELECT COUNT(*) AS n FROM slow WHERE email = 'new-{email}'")[0]['n']
    return s != 200 and left == 0                       # the row beside the duplicate must not stay either


def check(c, rows, when):
    wrong = []
    n = c.rows('SELECT COUNT(*) AS n FROM slow')[0]['n']
    if n != rows:
        wrong.append(f'{when}: {n} rows instead of {rows}')
    for i in (0, rows//2, rows-1):
        got = c.rows(f"SELECT name FROM slow WHERE email = 'u{i}@x'")
        if got != [{'name': f'u{i}'}]:
            wrong.append(f'{when}: u{i}@x gives {got}')
        if not refused(c, f'u{i}@x'):
            wrong.append(f'{when}: duplicate u{i}@x accepted')
    return wrong


def measure(reds, v, o):
    with server(reds[v], o.work, 'ref') as s:
        c = Client(s.port, 600)
        c.sql('CREATE TABLE ref (email TEXT, name TEXT, outside_id TEXT)')
        c.sql('CREATE UNIQUE INDEX ref_email ON ref (email) USING HASH')
        a = load(c, 'ref', o.rows)
        one_ref = singles(c, 'ref', o.rows)
        c.close()
    with server(reds[v], o.work, 'unique') as s:
        c = Client(s.port, 600)
        c.sql('CREATE TABLE slow (email TEXT UNIQUE, name TEXT, outside_id TEXT)')
        b = load(c, 'slow', o.rows)
        n = len(b)*BATCH
        one = one_ref, singles(c, 'slow', n)
        wrong = check(c, n+len(one[1]), 'before the restart')
        c.close()
        s.restart()
        wrong += check(Client(s.port, 600), n+len(one[1]), 'after the restart')
    last = max(4, len(b)//10)
    return dict(wanted=o.rows, rows=n, stopped_early=n < o.rows, batch_s=dict(ref=median(a[-last:]), unique=median(b[-last:]), unique_longest=max(b), unique_middle=median(b[len(b)//4:len(b)//2])),
                total_s=dict(ref=sum(a), unique=sum(b)), single_ms=dict(ref_p50=median(one[0]), unique_p50=median(one[1]), unique_p95=pct(one[1], .95)),
                every_20th_batch=[round(x, 3) for x in b[::20]], wrong=wrong)


def judge(by):
    f = by['fix']
    worst = lambda get: max(get(r) for r in f)
    return [limit('rows loaded, smallest run', min(r['rows'] for r in f), least=f[0]['wanted']),
            limit('last 500 rows, against the HASH index', worst(lambda r: r['batch_s']['unique']/r['batch_s']['ref']), most=2),
            limit('growth of 500 rows, second quarter to last tenth', worst(lambda r: r['batch_s']['unique']/r['batch_s']['unique_middle']), most=1.5),
            limit('longest 500 rows, seconds', worst(lambda r: r['batch_s']['unique_longest']), most=2),
            limit('one INSERT, p50 against the HASH index', worst(lambda r: r['single_ms']['unique_p50']/r['single_ms']['ref_p50']), most=2)]


if __name__ == '__main__':
    main(__doc__, measure, judge, extra=lambda ap: ap.add_argument('--rows', type=int, default=200_000))
