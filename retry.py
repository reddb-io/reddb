
import json, os, pathlib, shutil, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request

HERE = pathlib.Path(__file__).resolve().parent
RED = str(pathlib.Path(sys.argv[1]).resolve())

ENV = {k: v for k, v in os.environ.items() if not k.upper().startswith(('RED_', 'REDDB_'))}


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class Server:
    def __init__(self):
        (HERE / 'data').mkdir(exist_ok=True)
        self.folder = tempfile.mkdtemp(dir=HERE / 'data')
        self.http_port, self.red_port = free_port(), free_port()
        self.http = f'http://127.0.0.1:{self.http_port}'
        self.red = f'red://127.0.0.1:{self.red_port}'
        self.start()

    def start(self):
        self.log = open(pathlib.Path(self.folder) / 'server.txt', 'a')
        self.process = subprocess.Popen(
            [RED, 'server', '--path', str(pathlib.Path(self.folder) / 'data.rdb'),
             '--http-bind', f'127.0.0.1:{self.http_port}', '--wire-bind', f'127.0.0.1:{self.red_port}'],
            env=ENV, stdout=self.log, stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                urllib.request.urlopen(self.http + '/health/live', timeout=2)
                return
            except OSError:
                time.sleep(0.2)
        raise SystemExit('the server did not start, see ' + self.folder)

    def kill(self):
        self.process.kill()
        self.process.wait()
        self.log.close()

    def end(self):
        self.kill()
        shutil.rmtree(self.folder, ignore_errors=True)

    def query(self, sql):
        request = urllib.request.Request(self.http + '/query', json.dumps({'query': sql}).encode(), {'content-type': 'application/json'})
        with urllib.request.urlopen(request, timeout=30) as answer:
            return [r['values'] for r in json.loads(answer.read())['result']['records']]


def b776(server):
    for limit in (1, 3, 5):
        name = f'jobs{limit}'
        server.query(f'CREATE QUEUE {name} WORK MAX_ATTEMPTS {limit}')
        server.query(f'QUEUE GROUP CREATE {name} g')
        server.query(f"QUEUE PUSH {name} 'job'")
        counts = []
        while len(counts) < 20:
            rows = server.query(f'QUEUE READ {name} GROUP g CONSUMER w COUNT 1')
            if not rows:
                break
            counts.append(rows[0]['delivery_count'])
            server.query(f"QUEUE NACK {name} WITH delivery_id = '{rows[0]['delivery_id']}'")
        good = counts == list(range(1, limit + 1))
        print('PASS' if good else 'FAIL', f'B-776 MAX_ATTEMPTS {limit}', '| delivery_count', counts, flush=True)


        assert good, counts

server = Server()
try:
    server.query('CREATE TABLE labels (id INT PRIMARY KEY, email TEXT)')
    server.query('CREATE INDEX labels_email ON labels (email) USING BTREE')
    for offset in range(0,20000,1000):
        rows=','.join(f"({i},'user{i}@example.com')" for i in range(offset,offset+1000))
        server.query("INSERT INTO labels (id,email) VALUES "+rows)
    def verify_prefix():
        found=server.query("SELECT id,email FROM labels WHERE email LIKE 'user1038%' ORDER BY id")
        assert [(x["id"],x["email"]) for x in found] == [(i,f"user{i}@example.com") for i in range(20000) if str(i).startswith("1038")], found
        print("PASS prefix 11 expected matches")
    verify_prefix()
    b776(server)
    def restart():
        server.kill()
        server.start()
        for _ in range(150):
            try:
                if urllib.request.urlopen(server.http + '/health/ready',timeout=1).status==200: return
            except OSError: time.sleep(.1)
        raise AssertionError("not ready after restart")
    for q,dlq in [("ordinary",""),("recover"," WITH DLQ dead")]:
        server.query(f"CREATE QUEUE {q} WORK MAX_ATTEMPTS 3{dlq}")
        server.query(f"QUEUE GROUP CREATE {q} g")
        server.query(f"QUEUE PUSH {q} 'task'")
        read=f"QUEUE READ {q} GROUP g CONSUMER w COUNT 1"
        counts=[]
        for attempt in (1,2,3):
            row,=server.query(read)
            counts.append(row["delivery_count"])
            assert row["delivery_count"]==attempt and row["payload"]=="task",row
            server.query(f"QUEUE NACK {q} WITH delivery_id = '{row['delivery_id']}'")
            restart()
            if dlq:
                assert [msg["payload"] for msg in server.query("QUEUE PEEK dead 2")] == (["task"] if attempt==3 else []),attempt
        assert not server.query(read)
        assert server.query(f"QUEUE LEN {q}")[0]["len"]==0
        print("PASS forced restart after every NACK",q,counts)
    verify_prefix()
finally:
    server.end()