"""A range gets another owner while a client of the old owner has a transaction open. Does every copy hold the same rows afterwards?
range_owner.py name=PROGRAM...    three servers on this machine, throwaway data"""
import http.client, json, os, secrets, socket, subprocess, sys, tempfile, time
import psycopg2

PROGRAMS = dict(a.split("=", 1) for a in sys.argv[1:])


def request(port, path, body, timeout=60):
    con = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        con.request("POST" if body is not None else "GET", path, json.dumps(body) if body is not None else None, {"Content-Type": "application/json"})
        answer = con.getresponse()
        return answer.status, answer.read().decode("utf-8", "replace")
    except OSError as error: return 0, repr(error)
    finally: con.close()


def query(port, sql, limit=40):
    """Again while the cluster is not ready, but not after an answer that says why."""
    end = time.monotonic() + limit
    while True:
        status, text = request(port, "/query", {"query": sql})
        if status == 200 or time.monotonic() > end: return status, text
        time.sleep(0.4)


def table(port, name):
    status, text = query(port, f"SELECT id, n FROM {name}")
    if status != 200: return f"{status} {text[:200]}"
    return {int(r["values"]["id"]): int(r["values"]["n"]) for r in json.loads(text)["result"]["records"]}


def ranges(port, name):
    """(range, owner) of a table, wherever the answer has them."""
    found = []
    def walk(x):
        if isinstance(x, dict):
            if x.get("collection") == name and "range_id" in x: found.append((x["range_id"], x.get("owner_id") or x.get("owner")))
            for v in x.values(): walk(v)
        elif isinstance(x, list):
            for v in x: walk(v)
    for path in ("/cluster/status", "/cluster/topology"):
        status, text = request(port, path, None)
        if status == 200: walk(json.loads(text))
        if found: break
    return sorted(set(found), key=str)


class Cluster:
    def __init__(self, program):
        self.program, self.root = os.path.abspath(program), tempfile.mkdtemp()
        sockets = [socket.socket() for _ in range(12)]
        for s in sockets: s.bind(("127.0.0.1", 0))
        ports = [s.getsockname()[1] for s in sockets]
        for s in sockets: s.close()
        self.nodes = [ports[n:n + 4] for n in range(0, 12, 4)]
        self.peers = ",".join(f"node-{i}=grpc=http://127.0.0.1:{g};http=http://127.0.0.1:{h};redwire=127.0.0.1:{w}" for i, (h, g, w, _) in enumerate(self.nodes, 1))
        self.shared = secrets.token_hex(32); self.procs = [self.start(i) for i in range(3)]

    def start(self, i):
        h, g, w, p = self.nodes[i]
        env = {k: v for k, v in os.environ.items() if not k.startswith(("REDDB_", "RED_"))}
        env.update(REDDB_AUTH="false", REDDB_REQUIRE_AUTH="false", REDDB_VAULT="false", REDDB_BOOTSTRAP_PRESET="simple", REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID="owner",
                   REDDB_CLUSTER_REPLICATION_FACTOR="3", REDDB_CLUSTER_COMMIT_POLICY="quorum", REDDB_CLUSTER_RANGES_PER_COLLECTION="1", REDDB_CLUSTER_PEERS=self.peers,
                   REDDB_NODE_ID=f"node-{i + 1}", REDDB_SUPERVISOR_SHARED_SECRET=self.shared,
                   REDDB_CLUSTER_VOTERS="node-1,node-2,node-3", REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c")
        log = open(os.path.join(self.root, f"node-{i + 1}.log"), "ab")
        return subprocess.Popen([self.program, "server", "--role", "cluster-member", "--no-auth", "--workers", "2", "--path", os.path.join(self.root, f"node-{i + 1}.rdb"),
                                 "--grpc-bind", f"127.0.0.1:{g}", "--http-bind", f"127.0.0.1:{h}", "--wire-bind", f"127.0.0.1:{w}", "--pg-bind", f"127.0.0.1:{p}"],
                                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)

    def stop(self):
        for p in self.procs: p.kill(); p.wait(30)

    def move(self, name, owner):
        """The range of a table to one server. Again while it says that something changed."""
        end = time.monotonic() + 60
        while True:
            now = ranges(self.nodes[0][0], name)
            if not now: raise SystemExit(f"FAILED: no range of {name}: " + str(request(self.nodes[0][0], "/cluster/status", None))[:1500])
            if now[0][1] == owner: return "ok"
            status, text = request(self.nodes[0][0], "/cluster/rebalance", {"collection": name, "range_id": now[0][0], "new_owner_id": owner})
            if time.monotonic() > end: return f"{status} {text[:200]}"
            time.sleep(0.5)


wrong = 0
for program, path in PROGRAMS.items():
    cluster = Cluster(path)
    try:
        first, second = cluster.nodes[0], cluster.nodes[1]
        status, text = query(first[0], "CREATE TABLE warm (id INTEGER PRIMARY KEY, n INTEGER)", 120)
        if status != 200: raise SystemExit(f"FAILED: no cluster: {status} {text[:500]}\n" + open(os.path.join(cluster.root, "node-1.log")).read()[-2500:])
        print("| Program | Open change | ends with | answer of the client | rows on servers 1, 2, 3 against the confirmed ones |\n|---|---|---|---|---|")
        for n, (change, end) in enumerate([(None, None)] + [(c, e) for c in ("INSERT", "UPDATE") for e in ("COMMIT after", "ROLLBACK after", "ROLLBACK before", "never")]):
            name = f"t{n}"
            answer = query(first[0], f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, n INTEGER)")
            if answer[0] != 200: raise SystemExit(f"FAILED: CREATE {answer}")
            moved = cluster.move(name, "node-1")
            expected = {i: 0 for i in range(400)}
            answer = query(first[0], f"INSERT INTO {name} (id, n) VALUES " + ", ".join(f"({i}, 0)" for i in range(400)))
            if answer[0] != 200 or moved != "ok": raise SystemExit(f"FAILED: first rows {answer} {moved}")
            client = psycopg2.connect(host="127.0.0.1", port=first[3], user="reddb", dbname="reddb"); client.autocommit = True; cur = client.cursor()
            said, mine, either = "", {}, {}
            def run(sql):
                try: cur.execute(sql); return "ok"
                except psycopg2.Error as error: return str(error).strip().splitlines()[0][:140]
            if change:
                said = "BEGIN " + run("BEGIN")
                # A cluster takes one row by its key inside a transaction, no more. The new owner changes row 250 too.
                mine = {5000: 1} if change == "INSERT" else {250: 1}
                done = run(f"INSERT INTO {name} (id, n) VALUES (5000, 1)" if change == "INSERT" else f"UPDATE {name} SET n = 1 WHERE id = 250")
                if done != "ok": raise SystemExit(f"FAILED: the change itself was refused, nothing is tested: {done}")
                said += ", change ok"
                if end == "ROLLBACK before": said += ", ROLLBACK " + run("ROLLBACK")
            moved = cluster.move(name, "node-2")
            changes = [(f"UPDATE {name} SET n = 2 WHERE id >= 200 AND id < 400", {i: 2 for i in range(200, 400)}), (f"INSERT INTO {name} (id, n) VALUES " + ", ".join(f"({i}, 2)" for i in range(1000, 1100)), {i: 2 for i in range(1000, 1100)})]
            for sql, rows in changes:
                answer = query(second[0], sql, 20)
                if answer[0] == 200: expected.update(rows)
                else: said += f", new owner refused: {answer[0]} {answer[1][:120]}"
            if end and end.endswith("after"):
                word = end.split()[0]; result = run(word); said += f", {word} {result}"
                if word == "COMMIT" and result == "ok":
                    if change == "INSERT": expected.update(mine)
                    else: either = {250: (1, 2)}   # both owners said OK for this row
            state, seen = [], []
            for i, node in enumerate(cluster.nodes):
                there = cluster.move(name, f"node-{i + 1}"); time.sleep(0.5); found = table(node[0], name)
                if isinstance(found, str): state.append(f"no answer: {found}"); continue
                seen.append(found.get(250))
                missing = sum(found.get(k) not in either.get(k, (v,)) for k, v in expected.items()); extra = sum(k not in expected for k in found)
                state.append(("right" if missing + extra == 0 else f"WRONG {missing} missing or old, {extra} too many") + ("" if there == "ok" else f" (not moved: {there})"))
            if either: said += f", row 250 on the servers: {seen}"
            wrong += any(s != "right" for s in state) or len(set(seen)) != 1
            print(f"| {program} | {change} | {end} | {said}; move {moved} | {' / '.join(state)} |", flush=True)
            client.close()
    finally:
        cluster.stop()
        for i in range(3):
            text = open(os.path.join(cluster.root, f"node-{i + 1}.log"), errors="replace").read()
            for line in [x for x in text.splitlines() if "panicked" in x or " ERROR" in x][:4]: print(f"LOG {program} node-{i + 1}: {line[:260]}")
print(f"RESULT done, cases that are not right: {wrong}")
