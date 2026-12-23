"""A table under steady updates: 100,000 rows, 10 clients, 500 updates per second in all, on a machine with nothing else to do.

Old versions left = `entities` in SHOW COLLECTIONS minus the rows of the table. One sample a minute. Never uses VACUUM or a checkpoint call.
"""
import threading, time
from common import Client, limit, main, median, pct, server

CLIENTS, STEP = 10, 500


def measure(reds, v, o):
    with server(reds[v], o.work, 'updates', {'REDDB_RUNTIME_RESULT_CACHE_ENABLED': 'false'}) as s:
        c = Client(s.port, 600)
        c.sql('CREATE TABLE t (id INT, n INT, pad TEXT)')
        for a in range(0, o.rows, STEP):
            c.sql('INSERT INTO t (id, n, pad) VALUES ' + ','.join(f"({i}, 0, '{'x'*400}')" for i in range(a, a+STEP)))
        c.sql('CREATE INDEX t_id ON t (id) USING HASH')
        stop, lock, waits, failed, samples = threading.Event(), threading.Lock(), [], [], []

        def writer(k):
            mine, part, i, at = Client(s.port, 600), o.rows//CLIENTS, 0, time.monotonic()
            while not stop.is_set():
                at = max(at+CLIENTS/o.rate, time.monotonic()-1)     # catches up at most one second
                time.sleep(max(0, at-time.monotonic()))
                i += 1
                t = time.monotonic()
                status, body = mine.raw(f'UPDATE t SET n = n + 1 WHERE id = {k*part+i*37 % part}')
                t = time.monotonic()-t
                with lock:
                    waits.append(t*1000)
                    if status != 200:
                        failed.append(body[:200])

        def sample(minute):
            stored = next(r['entities'] for r in c.rows('SHOW COLLECTIONS') if r.get('name') == 't')
            t = time.monotonic()
            c.rows('SELECT COUNT(*) AS n FROM t WHERE n >= 0')
            samples.append(dict(minute=minute, old_versions=stored-o.rows, select_ms=round((time.monotonic()-t)*1000), files_mb=s.size_mb(), updates=len(waits)))
            print('  ', v, samples[-1], flush=True)

        sample(0)
        threads, t0 = [threading.Thread(target=writer, args=(k,), daemon=True) for k in range(CLIENTS)], time.monotonic()
        for x in threads:
            x.start()
        for m in range(1, o.minutes+1):
            time.sleep(max(0, t0+60*m-time.monotonic()))
            sample(m)
        stop.set()
        for x in threads:
            x.join(120)
        wrong = [f'{len(failed)} updates failed, first: {failed[0]}'] if failed else []
        want = dict(c=o.rows, s=len(waits)-len(failed))
        for when in ('at the end', 'after a restart'):
            got = c.rows('SELECT COUNT(*) AS c, SUM(n) AS s FROM t')[0]
            if got != want:
                wrong.append(f'{when}: {got} instead of {want}')
            if when == 'at the end':
                c.close()
                s.restart()
                c = Client(s.port, 600)
    half = samples[len(samples)//2:]
    return dict(updates_per_s=round(len(waits)/(o.minutes*60)), old_versions_end=samples[-1]['old_versions'], old_versions_most=max(x['old_versions'] for x in half),
                select_growth=round(median(x['select_ms'] for x in samples[-3:])/samples[0]['select_ms'], 2), file_growth_second_half=round(half[-1]['files_mb']/half[0]['files_mb'], 3),
                wait_ms=dict(p50=round(pct(waits, .5), 2), p99=round(pct(waits, .99), 2), longest=round(max(waits)), over_500=sum(x > 500 for x in waits)), samples=samples, wrong=wrong)


def judge(by):
    f, b = by['fix'], by['v23']
    worst = lambda get: max(get(r) for r in f)
    mid = lambda runs, k: median(r['wait_ms'][k] for r in runs)
    return [limit('old versions left, second half', worst(lambda r: r['old_versions_most']), most=30_000),      # what one minute of updates makes
            limit('SELECT over the table, end against start', worst(lambda r: r['select_growth']), most=1.5),
            limit('file, growth in the second half', worst(lambda r: r['file_growth_second_half']), most=1.1),
            limit('updates per second against v1.62.23', median(r['updates_per_s'] for r in f)/median(r['updates_per_s'] for r in b), least=.98),
            limit('update p99, ms', worst(lambda r: r['wait_ms']['p99']), most=10),
            limit('longest update against v1.62.23', mid(f, 'longest')/mid(b, 'longest'), most=1.2),
            limit('updates over 500 ms, all runs', sum(r['wait_ms']['over_500'] for r in f), most=sum(r['wait_ms']['over_500'] for r in b))]


def extra(ap):
    ap.add_argument('--rows', type=int, default=100_000)
    ap.add_argument('--rate', type=int, default=500)
    ap.add_argument('--minutes', type=int, default=12)


if __name__ == '__main__':
    main(__doc__, measure, judge, extra=extra)
