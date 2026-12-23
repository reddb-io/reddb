"""Exact vector search with 8 clients while one writer adds 0, 1, 5, 10 or 50 inserts per second, 5 vectors each.

10,000 random vectors of 128 dimensions, windows of 10 seconds, result cache off. Compares with v1.62.12, which had no vector copy to rebuild,
and with v1.62.23. The server gets two CPUs and the clients the others, as on our own test machine. The right answers are calculated here from all vectors. The last window has no inserts again.
"""
import json, math, multiprocessing as mp, os, random, time
from common import Client, limit, main, median, pct, server

DIM, CLIENTS, QUERIES, PER_INSERT, K = 128, 8, 100, 5, 10
RATES = (0, 1, 5, 10, 50, 0)


def vectors(seed, count):
    rnd = random.Random(seed)
    return [[round(rnd.gauss(0, 1), 4) for _ in range(DIM)] for _ in range(count)]


def text(v):
    return '['+', '.join(f'{x:.4f}' for x in v)+']'


def insert(first, batch):
    return 'INSERT INTO v VECTOR (embedding, content) VALUES ' + ', '.join(f"({text(v)}, 'c{first+i}')" for i, v in enumerate(batch))


def find(q):
    return f'VECTOR SEARCH v SIMILAR TO {text(q)} MODE EXACT LIMIT {K}'


def names(body):
    r = json.loads(body)['result']['records']
    return [x['values']['content'] for x in r]


def unit(v):
    n = math.sqrt(sum(x*x for x in v))
    return [x/n for x in v]


def other_cpus():
    if hasattr(os, 'sched_setaffinity') and os.cpu_count() >= 4:
        os.sched_setaffinity(0, range(2, os.cpu_count()))


def client(w, port, length, bodies, ready, go, out):
    other_cpus()
    c = Client(port, 60)
    ready.wait(120)
    go.wait()
    end, took, bad, i = time.monotonic()+length, [], 0, w*13
    while (t := time.monotonic()) < end:
        s, b = c.ask('/query', bodies[i % QUERIES])
        took.append((time.monotonic()-t)*1000)
        bad += s != 200 or b.count('"content"') < K
        i += 1
    out.put(('search', took, bad))


def writer(port, length, rate, statements, ready, go, out):
    other_cpus()
    c = Client(port, 60)
    ready.wait(120)
    go.wait()
    start, took, bad = time.monotonic(), [], 0
    for i, body in enumerate(statements):
        time.sleep(max(0, start+i/rate-time.monotonic()))
        if (t := time.monotonic()) > start+length:      # what didn't fit into the window isn't sent any more
            break
        s, b = c.ask('/query', body)
        took.append((time.monotonic()-t)*1000)
        bad += s != 200
    out.put(('write', took, bad))


def window(port, length, rate, bodies, statements):
    ctx = mp.get_context('spawn')
    ready, go, out = ctx.Barrier(CLIENTS+(rate > 0)+1), ctx.Event(), ctx.Queue()
    jobs = [ctx.Process(target=client, args=(w, port, length, bodies, ready, go, out)) for w in range(CLIENTS)]
    if rate:
        jobs.append(ctx.Process(target=writer, args=(port, length, rate, statements, ready, go, out)))
    for j in jobs:
        j.start()
    ready.wait(120)
    go.set()
    got = [out.get(timeout=length+120) for _ in jobs]
    for j in jobs:
        j.join(30)
    ms, ins = [x for k, t, _ in got if k == 'search' for x in t], [x for k, t, _ in got if k == 'write' for x in t]
    return dict(rate=rate, searches_per_s=round(len(ms)/length, 1), p50_ms=round(pct(ms, .5), 2), p95_ms=round(pct(ms, .95), 2), p99_ms=round(pct(ms, .99), 2),
                inserts_done=len(ins), inserts_sent=rate*length, insert_p50_ms=round(pct(ins, .5), 1) if ins else None, failed=sum(b for _, _, b in got)), len(ins)


def check(c, stored, asked, when):
    """Full precision over everything stored. Rows with the same score to 1e-6 may change places."""
    wrong = []
    for q in asked:
        u = unit(q)
        scores = {name: sum(map(float.__mul__, u, v)) for name, v in stored.items()}
        best = sorted(scores.values(), reverse=True)[:K]
        s, b = c.raw(find(q))
        got = names(b) if s == 200 else []
        if len(set(got)) != K or any(abs(scores.get(g, 9)-x) > 1e-6 for g, x in zip(got, best)):
            wrong.append(f'{when}: {s} {got}')
    return wrong


def measure(reds, v, o):
    env = {'REDDB_RUNTIME_RESULT_CACHE_ENABLED': 'false', 'REDDB_DURABILITY': 'strict'}
    base, queries, new = vectors(1, o.rows), vectors(2, QUERIES), vectors(3, sum(RATES)*o.seconds*PER_INSERT)
    bodies = [json.dumps({'query': find(q)}) for q in queries]
    with server(reds[v], o.work, 'search', env, cpus='0,1') as s:
        c = Client(s.port, 120)
        c.sql(f'CREATE VECTOR v DIM {DIM} METRIC cosine')
        for a in range(0, len(base), 20):               # more would pass the parser's limit of 8,192 tokens
            c.sql(insert(a, base[a:a+20]))
        stored = {f'c{i}': unit(x) for i, x in enumerate(base)}
        wrong, windows = check(c, stored, queries[:5], 'after the load'), []
        window(s.port, 5, 0, bodies, [])                # warm-up, not scored
        for rate in RATES:
            batches = [new[i:i+PER_INSERT] for i in range(0, rate*o.seconds*PER_INSERT, PER_INSERT)]
            first = len(stored)
            row, done = window(s.port, o.seconds, rate, bodies, [json.dumps({'query': insert(first+i*PER_INSERT, b)}) for i, b in enumerate(batches)])
            new = new[len(batches)*PER_INSERT:]
            for b in batches[:done]:
                for x in b:
                    stored[f'c{len(stored)}'] = unit(x)
            windows.append(row)
            print('  ', v, row, flush=True)
            if row['failed']:
                wrong.append(f"{rate} inserts/s: {row['failed']} requests failed")
            wrong += check(c, stored, queries[:3], f'after {rate} inserts/s')
        mine = vectors(4, 1)[0]                         # a search right after an insert must see it
        c.sql(insert(len(stored), [mine]))
        stored[f'c{len(stored)}'] = unit(mine)
        wrong += check(c, stored, [mine], 'right after its own insert')
    return dict(windows=windows, wrong=wrong)


def judge(by):
    def mid(v, i, key):
        return median(r['windows'][i][key] for r in by[v])
    lines = []
    for i, rate in enumerate(RATES):
        name = f'{rate} inserts/s' + (' at the end' if i else '') if not rate else f'{rate} inserts/s'
        if not rate:
            lines += [limit(f'{name}: searches/s against v1.62.23', mid('fix', i, 'searches_per_s')/mid('v23', i, 'searches_per_s'), least=.9)]
            lines += [limit(f'{name}: {p} against v1.62.23', mid('fix', i, p)/mid('v23', i, p), most=1.1) for p in ('p50_ms', 'p95_ms')]
            continue
        lines += [limit(f'{name}: inserts finished', mid('fix', i, 'inserts_done')/mid('fix', i, 'inserts_sent'), least=.99)]
        if mid('v12', i, 'inserts_done') >= .95*mid('v12', i, 'inserts_sent'):      # v1.62.12 keeps up: not slower than it, with the official 10%
            lines += [limit(f'{name}: searches/s against v1.62.12', mid('fix', i, 'searches_per_s')/mid('v12', i, 'searches_per_s'), least=.9)]
            lines += [limit(f'{name}: {p} against v1.62.12', mid('fix', i, p)/mid('v12', i, p), most=1.1) for p in ('p50_ms', 'p95_ms')]
        else:
            lines += [limit(f'{name}: searches/s against v1.62.12, which fell behind', mid('fix', i, 'searches_per_s')/mid('v12', i, 'searches_per_s'), least=1)]
    return lines


def extra(ap):
    ap.add_argument('--rows', type=int, default=10_000)
    ap.add_argument('--seconds', type=int, default=10)


if __name__ == '__main__':
    main(__doc__, measure, judge, versions=('v12', 'v23'), extra=extra)
