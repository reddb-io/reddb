import collections, concurrent.futures, glob, http.client, json, os, re, sys, time
from replica_support import CLIENTS, WORK, PRIMARY, REPLICA, start, procs, one, sql
N = 16384
target = os.environ['TRACE_TARGET']
port = REPLICA if target == 'replica' else PRIMARY
table = 'CREATE TABLE t (id INT PRIMARY KEY, client INT, note TEXT)'
def caught_up(n):
    end = time.monotonic() + 90
    while time.monotonic() < end:
        if one(port, "SELECT COUNT(*) AS n FROM t") == [n]: return
        time.sleep(0.02)
    raise RuntimeError('count mismatch')
def insert(client):
    h = http.client.HTTPConnection("127.0.0.1", PRIMARY, timeout=30)
    try:
        for key in range(client, N, CLIENTS):
            statement = f"INSERT INTO t (id, client, note) VALUES ({key}, {client}, 'note {key} of a small row')"
            h.request("POST","/query",json.dumps({"query":statement}),{"content-type":"application/json"})
            r = h.getresponse()
            result = json.loads(r.read())
            assert r.status==200 and 'error' not in result,result
    finally:
        h.close()
try:
    if target == 'replica':
        start('primary',PRIMARY,'--role','primary')
    else:
        start('single',PRIMARY)
    assert 'error' not in sql(PRIMARY,table)
    if target == 'replica':
        start(target,port,'--role','replica','--primary-addr',f'http://127.0.0.1:{PRIMARY+1}')
    caught_up(0)
    time.sleep(.4)
    begin = time.time()
    with concurrent.futures.ThreadPoolExecutor(CLIENTS) as pool:
        list(pool.map(insert,range(CLIENTS)))
    caught_up(N)
    time.sleep(4)
    end = time.time()
    result = sql(port,'SELECT id, client, note FROM t')['result']['records']
    assert sorted((r['values']['id'],r['values']['client'],r['values']['note']) for r in result)==[(i,i%CLIENTS,f'note {i} of a small row') for i in range(N)]
finally:
    for proc in procs.values():
        if proc.poll() is None: proc.kill()
        proc.wait()
counts = collections.defaultdict(lambda:[0,0,0])
root = os.path.join(WORK,target)+"/"
for fname in glob.glob(WORK+'/trace.*'):
    for line in open(fname,errors='replace'):
        if not line[:1].isdigit(): continue
        if not begin <= float(line.split()[0]) < end: continue
        m = re.match(r'^\S+\s+(\w+)\(\d+<([^>]+)>.*\)\s+=\s+(-?\d+)',line)
        if not m:
            if root in line: raise RuntimeError('incomplete file event: '+line[:140])
            continue
        call,path,n=m.groups()
        if not path.startswith(root): continue
        n=int(n)
        assert n >= 0,(call,path,n)
        info=counts[path[len(root):]]
        if call in ('fsync','fdatasync'):
            info[2]+=1
        else:
            info[0]+=n
            info[1]+=1
totals = [sum(row[k] for row in counts.values()) for k in range(3)]
assert totals[0] > 0,totals
groups=collections.defaultdict(lambda: [0,0,0,0])
for path,values in counts.items():
    key='relay temporary files' if '/relay-' in path and path.endswith('.tmp') else 'relay directories' if '/relay/' in path else path
    slot=groups[key]
    for i,n in enumerate(values): slot[i]+=n
    slot[3]+=1
for path,values in sorted(groups.items(),key=lambda pair:-pair[1][0]):
    print('FILE',target,CLIENTS,path,'bytes,writes,syncs,files',values)
print('TOTAL',target,CLIENTS,N,'per row bytes,writes,syncs', [round(v/N,5) for v in totals])
