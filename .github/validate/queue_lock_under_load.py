# usage: python queue_lock_under_load.py <red executable> [rounds] [port]
# One client on a computer without free CPU time: does a CREATE QUEUE after a restart wait 30 s for the catalog lock?
import http.client, json, multiprocessing, os, shutil, socket, subprocess, sys, tempfile, time
def burn():
    while True: sum(range(10000))
if __name__ == '__main__':
    exe = os.path.abspath(sys.argv[1]); rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 60; port = int(sys.argv[3]) if len(sys.argv) > 3 else 18990
    d = tempfile.mkdtemp(prefix='qlk-'); conn = None; slow = []; errors = []; proc = None; done = 0
    def q(sql):
        global conn
        for _ in range(3):
            conn = conn or http.client.HTTPConnection('127.0.0.1', port, timeout=90)
            t = time.time()
            try: conn.request('POST', '/query', json.dumps({'query': sql}), {'Content-Type': 'application/json'}); r = conn.getresponse(); b = r.read()
            except (http.client.HTTPException, OSError): conn.close(); conn = None; time.sleep(.1); continue
            if time.time() - t > 10: slow.append((round(time.time() - t), sql[:60]))
            if r.status != 200: errors.append((sql[:60], b.decode()[:160])); return []
            return [x.get('values') or x for x in (json.loads(b).get('result') or {}).get('records') or []]
        errors.append((sql[:60], 'no answer')); return []
    def start():
        global proc, conn
        if proc: proc.kill(); proc.wait(); conn = None
        proc = subprocess.Popen((['nice', '-n', '10'] if os.name != 'nt' else []) + [exe, 'server', '--path', os.path.join(d, 'data.rdb'), '--http-bind', '127.0.0.1:%d' % port, '--grpc-bind', '127.0.0.1:%d' % (port + 1), '--wire-bind', '127.0.0.1:%d' % (port + 2), '--workers', '4'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(900):
            try: socket.create_connection(('127.0.0.1', port), 1).close(); return
            except OSError: time.sleep(.1)
    hogs = [multiprocessing.Process(target=burn, daemon=True) for _ in range(3 * os.cpu_count())]
    for h in hogs: h.start()
    try:
        start(); end = time.time() + 1500
        while done < rounds and time.time() < end:
            n = 'k%d' % done; kind, mode = ('FANOUT', 'WORK')[done % 2], ('VOLATILE', 'DURABLE')[done // 2 % 2]
            q('CREATE QUEUE %s %s LEASE_DURABILITY %s' % (n, kind, mode)); q('QUEUE GROUP CREATE %s g' % n); q("QUEUE PUSH %s BATCH ('a','b','c','d')" % n); q('QUEUE READ %s GROUP g CONSUMER a COUNT 2' % n)
            q('ALTER QUEUE %s SET LEASE_DURABILITY %s' % (n, ('DURABLE', 'VOLATILE')[done // 2 % 2])); r = q('QUEUE READ %s GROUP g CONSUMER b COUNT 9' % n)
            if r: q('QUEUE ACK %s BATCH GROUP g (%s)' % (n, ', '.join("'%s'" % x['message_id'] for x in r)))
            start(); q('QUEUE READ %s GROUP g CONSUMER b COUNT 9' % n); done += 1
        print(sys.argv[1], 'rounds', done, 'errors', len(errors), errors[:3], 'slower than 10 s', len(slow), slow[:5])
    finally:
        for h in hogs: h.terminate()
        proc.kill(); shutil.rmtree(d, ignore_errors=True)
    sys.exit(bool(errors))
