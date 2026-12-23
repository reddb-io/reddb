# usage: python join_subquery.py <red executable>
# B-413: a subquery in the WHERE of a JOIN. An error that changes nothing is a note, wrong rows are WRONG.
import os, shutil, sys, tempfile
exe = os.path.abspath(sys.argv[1])
sys.argv = ['compare_types.py', exe, os.path.join(tempfile.gettempdir(), 'unused')]
os.environ['B402_PORT'] = '18650'
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_types as C
folder = tempfile.mkdtemp(prefix='b413-')
s = C.Server(folder); s.start()
USERS, ORDERS, BLOCKED = {1, 2, 3, 4, 5, 6}, {1: 10, 2: 20, 3: 30, 4: 40}, {2, 4, 6}
buys = set(ORDERS)
CONDS = [  # (WHERE of the JOIN, the users it chooses)
    ('u.id NOT IN (SELECT user_id FROM blocked)', buys - BLOCKED), ('NOT (u.id IN (SELECT user_id FROM blocked))', buys - BLOCKED), ('u.id IN (SELECT user_id FROM blocked)', buys & BLOCKED),
    ('u.id = (SELECT MIN(user_id) FROM blocked)', {2}), ('u.id <> (SELECT MIN(user_id) FROM blocked)', buys - {2}), ('NOT (u.id = (SELECT MIN(user_id) FROM blocked))', buys - {2}), ('u.id > (SELECT MIN(user_id) FROM blocked)', {3, 4}),
    ('o.total >= 20 AND u.id NOT IN (SELECT user_id FROM blocked)', {3}), ('u.id = 1 OR u.id IN (SELECT user_id FROM blocked)', {1, 2, 4}), ('u.id IN (SELECT user_id FROM empty_one)', set()), ('u.id NOT IN (SELECT user_id FROM empty_one)', buys),
    ('u.id NOT IN (SELECT user_id FROM blocked WHERE user_id > 3)', {1, 2, 3})]
total = bad = refused = n = 0
def fill(): s.must('INSERT INTO users (id, mark) VALUES %s' % ', '.join('(%d, 0)' % i for i in sorted(USERS)))
def ids(sql): return C.ids(s.must('%s -- %d' % (sql, n)))
def check(when, what, sql, params, got, error, want):
    global total, bad, refused
    total += 1
    if error and not got: refused += 1; print('note  %-16s %-14s %s -> %s' % (when, what, sql, error[-90:].replace('\n', ' ')))
    elif got != want: bad += 1; print('WRONG %-16s %-14s %s | right %s got %s' % (when, what, sql, sorted(want), sorted(got)))
def every(when):
    global n
    for cond, want in CONDS:
        for join in ('JOIN', 'LEFT JOIN'):
            n += 1
            # In a LEFT JOIN users without an order stay in, so ask for an order.
            chosen = 'SELECT u.id FROM users u %s orders o ON o.user_id = u.id WHERE %s(%s)' % (join, 'o.user_id IS NOT NULL AND ' if join != 'JOIN' else '', cond)
            rows, e = s.q('%s -- %d' % (chosen, n)); check(when, 'SELECT', chosen, None, C.ids([{'id': next(iter(r.values()))} for r in rows or []]), e, want)
            sql = 'DELETE FROM users WHERE id IN (%s)' % chosen
            _, e = s.q('%s -- %d' % (sql, n)); left = ids('SELECT id FROM users'); s.must('DELETE FROM users'); fill()
            check(when, 'DELETE', sql, None, USERS - left, e, want)
            sql = 'INSERT INTO copies (id) %s' % chosen
            _, e = s.q('%s -- %d' % (sql, n)); got = ids('SELECT id FROM copies'); s.must('DELETE FROM copies')
            check(when, 'INSERT SELECT', sql, None, got, e, want)
try:
    for t, c in (('users', 'id INT, mark INT'), ('orders', 'user_id INT, total INT'), ('blocked', 'user_id INT'), ('empty_one', 'user_id INT'), ('copies', 'id INT')): s.must('CREATE TABLE %s (%s)' % (t, c))
    fill()
    s.must('INSERT INTO orders (user_id, total) VALUES %s' % ', '.join('(%d, %d)' % x for x in ORDERS.items())); s.must('INSERT INTO blocked (user_id) VALUES %s' % ', '.join('(%d)' % i for i in sorted(BLOCKED)))
    every('before'); s.restart_from_disk(); every('after a restart')
finally:
    s.stop(); shutil.rmtree(folder, ignore_errors=True)
print('RESULT: %s, %d checks, %d wrong, %d with an error' % ('FAIL' if bad else 'PASS', total, bad, refused))
sys.exit(1 if bad else 0)
