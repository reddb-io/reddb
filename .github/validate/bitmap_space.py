# python bitmap_space.py PUBLISHED AFTER   B-693: what the folder holds. MB per file after the load, after each checkpoint, after a normal stop. ROWS rows.
import os, shutil, sys
sys.argv = ['bitmap.py', 'x.json', 'x', sys.argv[2], sys.argv[1]] + sys.argv[3:]
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'bitmap.py')).read(); exec(src[:src.index("note = lambda")])
def files(d): return {os.path.relpath(os.path.join(a, f), d): round(os.path.getsize(os.path.join(a, f)) / 1e6, 1) for a, _, fs in os.walk(d) for f in fs if os.path.getsize(os.path.join(a, f)) > 1e5}
def show(what, d): print(f'{what:52} {mb(d):8} MB  {files(d)}', flush=True)
def steps(name, red, d):
    s = Server(red, d); s.sql("UPDATE orders SET status = 'refunded' WHERE id = 0")
    for n in range(5):
        t = time.perf_counter(); s.q('/checkpoint', {}); took = time.perf_counter() - t; time.sleep(2); show(f'{name}: checkpoint {n + 1}, {took:.1f} s', d)
        for i in range(100): s.sql(f"UPDATE orders SET customer = {i} WHERE id = {i * 97 + n}")
    s.end(); show(f'{name}: after a normal stop', d); s = Server(red, d); time.sleep(3); show(f'{name}: started again', d); s.end()
for kind in ('none', 'BITMAP', 'HASH', 'BTREE'):
    d = 'new-' + kind; os.mkdir(d); s = Server(published, d); sql = s.sql
    if kind != 'BITMAP': s.sql = lambda x: sql(x.replace('BITMAP', kind)) if kind != 'none' or not x.startswith('CREATE INDEX') else None
    load(s, SCALE); show(f'v1.62.24, new table, index {kind}: loaded', d); s.q('/checkpoint', {}); time.sleep(2); show(f'v1.62.24, {kind}: checkpoint', d); s.end(); show(f'v1.62.24, {kind}: after a normal stop', d)
    if kind == 'BITMAP': shutil.copytree(d, 'up')
    steps(f'v1.62.24, {kind}', published, d); shutil.rmtree(d)
steps('opened by the new version', after, 'up')
