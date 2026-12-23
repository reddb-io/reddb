"""Where does the time go when documents are returned?   python3 -I doc_cost.py <red> <time|states|stacks|allocs|calls> [form,form]
24,500 documents of ~420 bytes as in suite_b, 245 of them match. RedWire, one connection. `stacks` (gdb) and `allocs` (sudo bpftrace) need a file with symbols.
time: latency, CPU per thread, waits, disk reads     calls: system calls of one query (strace)     allocs: allocations of one query"""
import collections, json, os, pathlib, re, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, threading, time, urllib.request
BIN, MODE = sys.argv[1:3]; FORMS = sys.argv[3].split(',') if len(sys.argv) > 3 else None; DOCS = int(os.environ.get('DOCS', 24500))
def port():
    s = socket.socket(); s.bind(('127.0.0.1', 0)); p = s.getsockname()[1]; s.close(); return p
class Wire:
    def __init__(self, p):
        self.s = socket.create_connection(('127.0.0.1', p), 600); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.n = 0; self.s.sendall(b'\xfe\x01')
        self.send(0x10, json.dumps({'versions': [1], 'auth_methods': ['anonymous'], 'features': 1, 'client_name': 'x'}).encode()); assert self.recv()[0] == 0x11; self.send(0x13, b'{}'); assert self.recv()[0] == 0x14
    def send(self, kind, body): self.n += 1; self.s.sendall(struct.pack('<IBBHQ', 16 + len(body), kind, 0, 0, self.n) + body)
    def exact(self, n):
        b = bytearray()
        while len(b) < n: x = self.s.recv(min(1 << 20, n - len(b))); assert x, 'closed'; b += x
        return bytes(b)
    def recv(self): size, kind, *_ = struct.unpack('<IBBHQ', self.exact(16)); return kind, self.exact(size - 16)
    def raw(self, sql): b = sql.encode(); self.send(0x28, struct.pack('<I', len(b)) + b + struct.pack('<I', 0)); return self.recv()
    def q(self, sql): k, b = self.raw(sql); r = json.loads(b) if k == 2 else {'error': b[:300]}; assert k == 2 and r.get('ok') is not False, (sql[:100], r); return r['result']['records']
def doc(i):
    region = ("us-east", "us-west", "eu-west", "eu-central", "sa-east", "ap-south", "ap-east", "ca-central")[i % 8]
    return {"doc_id": i, "region": region, "tier": "vip" if i % 20 == 0 else "std", "score": i % 1000, "amount": round(10.0 + ((i * 37) % 500) * 0.25, 2), "active": i % 10 != 0, "tags": ["cloud", "edge", f"g{i % 8}"],
            "profile": {"org": f"org_{i % 50}", "country": region.split("-")[0].upper(), "prefs": {"theme": "dark", "alerts": i % 2 == 0}}, "note": f"{'N' * 180}_{i}"}
top = pathlib.Path(tempfile.mkdtemp(prefix='doc-', dir=os.environ.get('TMPDIR'))); env = {k: v for k, v in os.environ.items() if not k.startswith(('REDDB_', 'RED_'))}; H = W = pid = None; proc = None
def start(wrap=()):
    global H, W, proc, pid
    H, W = port(), port(); log = open(top / 'log', 'a'); proc = subprocess.Popen([*wrap, BIN, 'server', '--path', str(top / 'd.rdb'), '--http', '--http-bind', f'127.0.0.1:{H}', '--wire-bind', f'127.0.0.1:{W}'], env=env, stdout=log, stderr=log, start_new_session=True)
    for _ in range(600):
        time.sleep(.1)
        try: urllib.request.urlopen(f'http://127.0.0.1:{H}/health', timeout=2); break
        except urllib.error.HTTPError: break
        except Exception: assert proc.poll() is None, open(top / 'log').read()[-800:]
    pid = int(subprocess.run(['pgrep', '-P', str(proc.pid), '-f', 'server --path'], capture_output=True, text=True).stdout.split()[0]) if wrap else proc.pid
    c = Wire(W); c.q("SET CONFIG runtime.result_cache.enabled = false"); return c
def stop(): os.kill(pid, signal.SIGTERM); proc.wait(120)
P = 'SELECT doc_id, region, score, amount FROM d WHERE '
r = lambda k: f'score >= {k % 90 * 10} AND score < {k % 90 * 10 + 10}'
PLAIN = {'count': lambda k: f'SELECT COUNT(*) AS n FROM d WHERE {r(k)}', 'return': lambda k: P + r(k), 'one column': lambda k: f'SELECT doc_id FROM d WHERE {r(k)}', 'body': lambda k: f'SELECT * FROM d WHERE {r(k)}', 'less than': lambda k: P + 'score < 10', 'by id': lambda k: P + f'doc_id = {k * 97 % DOCS + 1}'}
def wanted(kind): return [f for f in PLAIN if FORMS is None or f in FORMS or f'{kind} {f}' in FORMS]
def threads():
    t = {}
    for d in pathlib.Path(f'/proc/{pid}/task').iterdir():
        try:
            f = (d / 'stat').read_text(); f = f[f.rindex(')') + 2:].split(); s = (d / 'status').read_text(); ss = (d / 'schedstat').read_text().split()
            t[d.name] = (int(ss[0]) / 1e6, int(ss[1]) / 1e6, int(re.search(r'\nvoluntary_ctxt_switches:\s+(\d+)', s)[1]), int(re.search(r'nonvoluntary_ctxt_switches:\s+(\d+)', s)[1]), (d / 'comm').read_text().strip(), int(f[12]) * 10)
        except (OSError, ValueError): pass
    return t
def io(): return {l.split()[0]: int(l.split()[1]) for l in open(f'/proc/{pid}/io')}
def measure(c, kind, name, sql, n=60):
    for k in range(5): rows = c.q(sql(k))
    a, i0, lat, size = threads(), io(), [], 0; t0 = time.time()
    for k in range(n): t = time.perf_counter(); _, b = c.raw(sql(k + 5)); lat.append(time.perf_counter() - t); size += len(b)
    wall = (time.time() - t0) * 1e3; b, i1 = threads(), io(); lat.sort()
    d = sorted(((b[x][0] - a.get(x, (0,) * 6)[0], b[x][1] - a.get(x, (0,) * 6)[1], b[x][2] - a.get(x, (0,) * 6)[2], b[x][3] - a.get(x, (0,) * 6)[3], b[x][4]) for x in b), reverse=True)
    print(f'{kind} {name:<10} {len(rows):4} rows {size / n / 1024:6.1f} KiB  50% {lat[n // 2] * 1e3:7.2f} ms  99% {lat[int(n * .99)] * 1e3:7.2f} ms | per query: CPU {sum(x[0] for x in d) / n:6.2f} ms, runnable but waiting for a core {sum(x[1] for x in d) / n:5.2f} ms, sleeps {sum(x[2] for x in d) / n:5.1f}, disk {(i1["read_bytes:"] - i0["read_bytes:"]) / n / 1024:.0f} KiB, read calls {(i1["syscr:"] - i0["syscr:"]) / n:.0f} ({(i1["rchar:"] - i0["rchar:"]) / n / 1024:.0f} KiB) | ' + ', '.join(f'{x[4]} {x[0] / n:.2f}' for x in d[:3] if x[0] / n > .05), flush=True)
def fill(c):
    c.q('CREATE DOCUMENT d')
    for i in range(1, DOCS + 1, 100): c.q('INSERT INTO d DOCUMENT VALUES ' + ','.join('(' + json.dumps(doc(x), separators=(',', ':')) + ')' for x in range(i, min(i + 100, DOCS + 1))))
def index(c): c.q('CREATE INDEX d_score ON d (score) USING BTREE'); c.q('CREATE INDEX d_id ON d (doc_id) USING HASH')
def gdb_stats(kind, name, text, n):
    incl, own, m, every = collections.Counter(), collections.Counter(), 0, 0
    for sample in [x.split('==DONE')[0] for x in text.split('==SAMPLE')[1:]]:
        every += 1; hit = False
        for thread in re.split(r'\nThread \d+ ', sample):
            f = [re.sub(r'::h[0-9a-f]{16}$', '', re.sub(r' \(.*', '', re.sub(r'^#\d+\s+(0x[0-9a-f]+ in )?', '', l))) for l in thread.splitlines() if l.startswith('#')]
            if not any(re.search(os.environ.get('INSIDE', 'execute_query|execute_bound|dispatch_query|handle_query|query_direct'), x) for x in f): continue
            hit = True; own[f[0]] += 1; [incl.update({x: 1}) for x in dict.fromkeys(f)]
        m += hit
    if every < n // 2: print('RAW', len(text), text[:1200], '....', text[-2500:])
    print(f'== {kind} {name}: {m} of {every} samples inside the statement\n-- top'); [print(f'{v:4}  {k[:170]}') for k, v in own.most_common(25)]; print('-- with everything below'); [print(f'{v:4}  {k[:170]}') for k, v in incl.most_common(int(os.environ.get('MOST', 90)))]
try:
    if MODE == 'states':
        # right after the load, after a normal stop, after a kill: the first two forms of FORMS (default: return, count)
        for state in ('after the load', 'after a normal stop', 'after a kill'):
            c = start(); fill(c)
            if state == 'after a normal stop': stop(); c = start()
            if state == 'after a kill': os.kill(pid, signal.SIGKILL); proc.wait(60); c = start()
            for kind in ('no index', 'index'):
                if kind == 'index': index(c)
                for name in FORMS or ('return', 'count'): print(f'{state:<20}', end=''); measure(c, kind, name, PLAIN[name])
            os.kill(pid, signal.SIGKILL); proc.wait(60); [shutil.rmtree(x) if x.is_dir() else x.unlink() for x in top.iterdir() if x.name != 'log']
        sys.exit()
    c = start(); fill(c); stop()
    if MODE == 'time':
        c = start()
        for kind in ('no index', 'index'):
            if kind == 'index': index(c)
            for name in wanted(kind): measure(c, kind, name, PLAIN[name])
        stop()
    elif MODE == 'calls':
        c = start(); index(c); stop(); c = start(('strace', '-f', '-c', '-o', str(top / 'calls')))
        for name in wanted('index'): [c.q(PLAIN[name](k)) for k in range(50)]
        os.kill(pid, signal.SIGTERM); proc.wait(120); print((top / 'calls').read_text()[:2500])
    else:
        script = top / 'gdb.txt'; head = 'set pagination off\nset confirm off\nset debuginfod enabled off\nset print frame-arguments none\nhandle SIGPIPE nostop noprint pass\nhandle SIGINT stop print nopass\nrun\n'
        for kind in ('no index', 'index'):
            if kind == 'index': c = start(); index(c); stop()
            for name in wanted(kind):
                sql = PLAIN[name]; before = (top / 'log').stat().st_size
                if MODE == 'stacks':
                    n = int(os.environ.get('SAMPLES', 150)); script.write_text(head + f'echo ==SAMPLE\\n\nthread apply all -c bt {os.environ.get("DEPTH", 60)}\necho ==DONE\\n\ncontinue\n' * n + 'continue\n'); c = start(('gdb', '-q', '--batch', '-x', str(script), '--args'))
                    [c.q(sql(k)) for k in range(5)]; done = []; t = threading.Thread(target=lambda: [c.raw(sql(k)) for k in iter(lambda: len(done) or 7, 1)]); t.start()
                    for i in range(n):
                        time.sleep(.1 + i % 7 * .011); os.kill(pid, signal.SIGINT); end = time.time() + 90  # the first one loads the symbols
                        while open(top / 'log', errors='replace').read()[before:].count('==DONE') <= i and time.time() < end: time.sleep(.05)
                    done.append(1); t.join(60); gdb_stats(kind, name, open(top / 'log', errors='replace').read()[before:], n)
                else:
                    # counted with bpftrace (sudo): allocations by size, and how often one document is decoded, copied or turned into JSON
                    n = 50; c = start(); rows = [len(c.q(sql(k))) for k in range(5)][-1]; table = subprocess.run(['nm', '-C', BIN], capture_output=True, text=True).stdout.splitlines(); raw = subprocess.run(['nm', BIN], capture_output=True, text=True).stdout.splitlines()
                    want = {'text of a document made': 'document_body_codec::decode_container_to_json', 'body decoded': 'document_body_codec::decode', 'body fields read': 'document_body_codec::read_field_by_name', 'one field decoded': 'document_body_codec::decode_value_at_offset', 'selected fields': 'document_body_codec::visit_selected_fields', 'stored row decoded': 'entity_codec::read_entity_from_reader', 'names of fields read': 'document_body_codec::field_names', 'JSON tree to text': 'serde_json::to_string', 'text to JSON tree': 'serde_json::from_str', 'value to JSON': 'value_json::json_bytes_to_json', 'fields added to a record': 'UnifiedRecord::set', 'documents built': 'records::fill_document_body_fields', 'page looked up': 'PageCache::with_page', 'statement': 'query_request::QueryRequestExecutor::execute_bound'}
                    probes = [f'uprobe:{BIN}:{f} {{ @n["{f}"] = count(); @b["{f}"] = sum(arg{a}); @size = hist(arg{a}); }}' for f, a in (('mi_malloc', 0), ('mi_malloc_aligned', 0), ('mi_zalloc', 0), ('mi_zalloc_aligned', 0), ('mi_realloc', 1), ('mi_realloc_aligned', 1)) if any(l.endswith(' ' + f) for l in raw)]
                    for label, name_ in want.items():
                        at = sorted({'0x' + l.split()[0].lstrip('0') for l in table if len(l.split()) > 2 and l.split()[1] in 'tT' and re.sub(r'<.*', '', re.sub(r'::h[0-9a-f]{16}$', '', l.split(None, 2)[2])).endswith(name_)})
                        if at: probes += [f'uprobe:{BIN}:{x} {{ @f["{label}"] = count(); }}' for x in at]
                        else: print('   no own function in this file (inlined):', label)
                    out = open(top / 'bpf', 'w'); b = subprocess.Popen(['sudo', 'bpftrace', '-q', '-e', 'BEGIN { printf("ready\n"); } ' + ' '.join(probes)], stdout=out, stderr=out); end = time.time() + 120
                    while 'ready' not in open(top / 'bpf').read() and b.poll() is None and time.time() < end: time.sleep(.2)
                    time.sleep(1); [c.raw(sql(k + 5)) for k in range(n)]; subprocess.run(['sudo', 'pkill', '-INT', 'bpftrace']); b.wait(60); out.close(); text = open(top / 'bpf').read(); print(f'== {kind} {name}: {rows} rows; per query and per returned row')
                    total = [0, 0]
                    for m in re.finditer(r'@(\w+)\[(.*?)\]: (\d+)', text):
                        v = int(m[3]) / n; total[0 if m[1] == 'n' else 1] += v if m[1] in 'nb' else 0; print(f'   {({"n": "calls of ", "b": "bytes in ", "f": ""})[m[1]] + m[2]:<34} {v:12.1f} {v / max(rows, 1):10.2f}')
                    print(f'   ALL: {total[0]:.0f} allocations, {total[1] / 1024:.0f} KiB per query; {total[0] / max(rows, 1):.1f} and {total[1] / max(rows, 1):.0f} bytes per row'); print('\n'.join(l for l in text.splitlines() if '|' in l or 'rror' in l)[:3000])
                os.kill(pid, signal.SIGKILL); proc.wait(60)
finally:
    try: os.kill(pid, signal.SIGKILL)
    except Exception: pass
    shutil.rmtree(top, ignore_errors=True)
