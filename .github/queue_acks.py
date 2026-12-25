"""queue_acks.py RED KILLS [server options]: PUSH with keys, READ, ACK and NACK from 8 connections while the server is killed.

A key whose PUSH was confirmed has a message, or a message that somebody took. A message whose removal
was confirmed, or that the server called gone, never comes back. Every PUSH has its own text."""
import http.client, json, os, random, shutil, signal, subprocess, sys, threading, time

RED, KILLS, OPTIONS = os.path.abspath(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]
PORT, WORK = 16200, os.path.abspath("acks")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}
rng = random.Random(int(os.environ.get("SEED", "855")))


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



class Refused(Exception):
    pass


class Client(threading.Thread):
    def __init__(self, number, seed):
        super().__init__(daemon=True)
        self.number, self.rng = number, random.Random(seed)
        # Texts by what is known about them, and the keys of confirmed PUSHes.
        self.keys, self.maybe, self.gone, self.maybe_gone, self.failed = set(), set(), set(), set(), []
        self.count = dict(push=0, read=0, ack=0, nack=0, refused=0)

    def run(self):
        line, step, held = Line(), 0, []
        while True:
            dice, doing = self.rng.random(), None
            try:
                if dice < .45:
                    step += 1
                    # Two clients use the same keys, each with its own text.
                    key = f"{ROUND}-{self.number // 2}-{step}"
                    text = f"{key}/{self.number}"
                    self.maybe.add(text)
                    line.ask(f"QUEUE PUSH q '{text}' DEDUP '{key}'")
                    self.keys.add(key)
                    self.count["push"] += 1
                elif dice < .7 or not held:
                    got = line.ask(f"QUEUE READ q GROUP g CONSUMER c{self.number} COUNT 1")
                    held += [(r["delivery_id"], r["payload"]) for r in got]
                    self.count["read"] += len(got)
                else:
                    delivery, text = held.pop(self.rng.randrange(len(held)))
                    nack = self.rng.random() < .2
                    doing = None if nack else text
                    try:
                        line.ask(f"QUEUE {'NACK' if nack else 'ACK'} q WITH delivery_id = '{delivery}'")
                        if not nack:
                            self.gone.add(text)
                        self.count["nack" if nack else "ack"] += 1
                    except RuntimeError as error:
                        # The lease ended, or another client had it.
                        if "deliver" not in str(error) and "lease" not in str(error) and "pending" not in str(error):
                            raise
                        self.count["refused"] += 1
                    if not nack and self.rng.random() < .2:
                        # A second ACK of the same delivery: the answer says that it is gone.
                        try:
                            line.ask(f"QUEUE ACK q WITH delivery_id = '{delivery}'")
                        except RuntimeError:
                            pass
            except Lost:
                if doing:
                    self.maybe_gone.add(doing)
                return
            except RuntimeError as error:
                self.failed.append(str(error))
                return


shutil.rmtree(WORK, True)
os.makedirs(WORK)
server = start()
first = Line()
first.ask("CREATE QUEUE q MAX_ATTEMPTS 1000000 LOCK_DEADLINE_MS 2000")
first.ask("QUEUE GROUP CREATE q g")
there, wrong, totals = set(), [], {}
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
    texts = [r["payload"] for r in Line().ask("SELECT payload FROM q")]
    now = set(texts)
    every = lambda name: set().union(*(getattr(c, name) for c in clients))
    keys, maybe, gone, doubt = every("keys"), every("maybe"), every("gone"), every("maybe_gone")
    for error in {e for c in clients for e in c.failed}:
        wrong.append(f"round {ROUND}: {error}")
    known = {t.split("/")[0] for t in now | gone | doubt}
    for name, found in (("removed and still there", gone & now),
                        ("there twice", {t for t in now if texts.count(t) > 1} if len(texts) != len(now) else set()),
                        ("unknown", now - there - maybe),
                        ("confirmed and lost", keys - known),
                        ("lost from an earlier round", there - now - gone - doubt)):
        if found:
            wrong.append(f"round {ROUND}: {name}: {sorted(found)[:5]} ({len(found)})")
    for c in clients:
        for name, n in c.count.items():
            totals[name] = totals.get(name, 0) + n
    there = now
    if len(now) > 3000:
        # Keep the rounds short.
        while got := Line().ask("QUEUE POP q COUNT 500"):
            there -= {r["payload"] for r in got}
        there = {r["payload"] for r in Line().ask("SELECT payload FROM q")}
server.kill()
print("KILLS", KILLS, " ".join(OPTIONS), json.dumps(totals), "wrong:", len(wrong), flush=True)
print("\n".join(wrong[:40]))
if min(totals[k] for k in ("push", "read", "ack", "nack")) < KILLS:
    raise SystemExit("too little was done")
sys.exit(bool(wrong))
