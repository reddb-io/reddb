"""queue_kills.py RED KILLS [server options]: PUSH and POP from 8 connections while the server is killed.

A confirmed PUSH is never lost, a confirmed POP never comes back, nobody gets a message twice.
A POP without an answer can have taken its messages: that many may be missing."""
import http.client, json, os, random, shutil, signal, subprocess, sys, threading, time

RED, KILLS, OPTIONS = os.path.abspath(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]
PORT, WORK = 16200, os.path.abspath("kills")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}
rng = random.Random(int(os.environ.get("SEED", "943")))


class Lost(Exception):
    pass


class Line:
    def __init__(self):
        self.http = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)

    def ask(self, sql):
        try:
            self.http.request("POST", "/query", json.dumps({"query": sql}), {"content-type": "application/json"})
            reply = self.http.getresponse()
            body = json.loads(reply.read())
        except (OSError, http.client.HTTPException, ValueError) as error:
            raise Lost(str(error))
        if reply.status != 200 or not body.get("ok", True):
            raise RuntimeError(f"{sql[:80]}: {reply.status} {str(body)[:300]}")
        return [r.get("values", r) for r in (body.get("result") or {}).get("records", [])]


def start():
    process = subprocess.Popen([RED, "server", f"--path={WORK}/a.rdb", "--no-auth", *OPTIONS, "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"],
                               env=ENV, stdout=open(WORK + "/log", "ab"), stderr=subprocess.STDOUT, cwd=WORK)
    for _ in range(1200):
        if process.poll() is not None:
            break
        try:
            Line().ask("SELECT 1")
            return process
        except (Lost, RuntimeError):
            time.sleep(.05)
    raise SystemExit("does not start: " + open(WORK + "/log", errors="replace").read()[-3000:])


class Client(threading.Thread):
    def __init__(self, number, seed):
        super().__init__(daemon=True)
        self.number, self.rng = number, random.Random(seed)
        self.pushed, self.maybe_pushed, self.popped, self.maybe_popped, self.failed = [], [], [], 0, []

    def run(self):
        line, step = Line(), 0
        while True:
            step += 1
            push, count = self.rng.random() < .52, self.rng.choice([1, 1, 1, 1, 3, 10])
            word = f"{ROUND}-{self.number}-{step}"
            try:
                if push:
                    line.ask(f"QUEUE PUSH q '{word}'")
                    self.pushed.append(word)
                else:
                    self.popped += [r["payload"] for r in line.ask(f"QUEUE POP q COUNT {count}")]
            except Lost:
                if push:
                    self.maybe_pushed.append(word)
                else:
                    self.maybe_popped += count
                return
            except RuntimeError as error:
                self.failed.append(str(error))
                return


shutil.rmtree(WORK, True)
os.makedirs(WORK)
server = start()
first = Line()
first.ask("CREATE QUEUE q")
waiting, wrong, totals = set(), [], dict(pushed=0, popped=0, in_doubt=0)
for ROUND in range(KILLS):
    clients = [Client(n, rng.random()) for n in range(8)]
    for client in clients:
        client.start()
    time.sleep(rng.uniform(.05, 1.2))
    if rng.random() < .3:
        threading.Thread(target=lambda: Line().http.request("POST", "/checkpoint", "{}"), daemon=True).start()
        time.sleep(rng.uniform(0, .05))
    server.send_signal(signal.SIGKILL)
    server.wait()
    for client in clients:
        client.join(90)
    server = start()
    line = Line()
    pushed = {w for c in clients for w in c.pushed}
    maybe = {w for c in clients for w in c.maybe_pushed}
    popped = [w for c in clients for w in c.popped]
    doubt = sum(c.maybe_popped for c in clients)
    for error in {e for c in clients for e in c.failed}:
        wrong.append(f"round {ROUND}: {error}")
    now, taken = [], []
    # Every tenth time all messages are taken, otherwise they are only read.
    if ROUND % 10 == 9 or ROUND == KILLS - 1:
        while got := [r["payload"] for r in line.ask("QUEUE POP q COUNT 100")]:
            taken += got
        now = taken
    else:
        now = [r["payload"] for r in line.ask("QUEUE PEEK q 1000000")]
    known = waiting | pushed | maybe
    for name, found in (("popped twice", [w for w in set(popped) if popped.count(w) > 1] if len(popped) != len(set(popped)) else []),
                        ("popped and still there", set(popped) & set(now)),
                        ("there twice", [w for w in set(now) if now.count(w) > 1] if len(now) != len(set(now)) else []),
                        ("unknown", (set(now) | set(popped)) - known)):
        if found:
            wrong.append(f"round {ROUND}: {name}: {sorted(found)[:5]} ({len(found)})")
    missing = (waiting | pushed) - set(popped) - set(now)
    if len(missing) > doubt:
        wrong.append(f"round {ROUND}: {len(missing)} messages missing, only {doubt} in doubt: {sorted(missing)[:5]}")
    totals["pushed"] += len(pushed)
    totals["popped"] += len(popped)
    totals["in_doubt"] += doubt
    waiting = set() if taken else set(now)
server.kill()
print("KILLS", KILLS, " ".join(OPTIONS), json.dumps(totals), "wrong:", len(wrong), flush=True)
print("\n".join(wrong[:40]))
sys.exit(bool(wrong))
