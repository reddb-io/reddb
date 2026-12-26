"""series.py before=RED after=RED: what a set of tags costs. Reads: 30,000 points with 10, 300 and 3,000 sets, before a save, after it and after
a restart. Writes: INSERTs of 100 points that all have new sets, with 100, 3,000 and 17,000 sets there. One client, HTTP, loopback."""
import http.client, json, os, shutil, signal, subprocess, sys, time

PROGRAMS = dict(a.split("=", 1) for a in sys.argv[1:])
FIRST, SECOND, PORT, GIVE_UP = 1_797_000_000 * 10**9, 10**9, 16400, 40
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def whole(value):
    """A number over 2^53 comes as {"$int": "..."}."""
    return int(next(iter(value.values()))) if isinstance(value, dict) else int(value)


class Server:
    def __init__(self, red, folder):
        self.red, self.folder = os.path.abspath(red), os.path.abspath("work/" + folder)
        shutil.rmtree(self.folder, ignore_errors=True)
        os.makedirs(self.folder)
        self.start()

    def start(self):
        log = open(self.folder + "/log", "ab")
        self.process = subprocess.Popen(["taskset", "-c", "0-1", self.red, "server", f"--path={self.folder}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}"],
                                        env=ENV, stdout=log, stderr=log, cwd=self.folder)
        for _ in range(600):
            try:
                if self.send("/query", {"query": "SELECT 1 AS n"}, 5)[0] == 200:
                    return
            except (OSError, http.client.HTTPException):
                time.sleep(.05)
        raise SystemExit("no start: " + open(self.folder + "/log", errors="replace").read()[-1500:])

    def send(self, path, body, limit=120):
        wire = http.client.HTTPConnection("127.0.0.1", PORT, timeout=limit)
        try:
            wire.request("POST", path, json.dumps(body), {"content-type": "application/json"})
            answer = wire.getresponse()
            return answer.status, answer.read()
        finally:
            wire.close()

    def must(self, sql):
        status, text = self.send("/query", {"query": sql})
        if status != 200:
            raise SystemExit(f"{status} {sql[:90]}: {text[:400]}")
        return json.loads(text)

    def stop(self, sign=signal.SIGTERM):
        self.process.send_signal(sign)
        self.process.wait(60)


def rows(numbers, sets):
    return "INSERT INTO people (metric, value, tags, timestamp) VALUES " + ",".join(
        f"""('people_visible',{i % 9},{{"instance_id":"one","session_id":"cam-{i % sets % 6}-{i % sets}","camera_id":"cam-{i % sets % 6}"}},{FIRST + i * SECOND})""" for i in numbers)


def ask(server, points, turn):
    low = turn
    sql = (f"SELECT timestamp AS ts, value AS people, tags FROM people WHERE metric = 'people_visible' AND tags.instance_id = 'one'"
           f" AND timestamp >= {FIRST + low * SECOND} ORDER BY timestamp DESC LIMIT 12000")
    began = time.time()
    try:
        status, text = server.send("/query", {"query": sql}, GIVE_UP)
    except OSError:
        server.stop(signal.SIGKILL)
        server.start()
        return None
    took = (time.time() - began) * 1000
    records = json.loads(text)["result"]["records"] if status == 200 else []
    got = [r.get("values", r) for r in records]
    if [whole(r["ts"]) for r in got] != [FIRST + i * SECOND for i in range(points - 1, low - 1, -1)][:12000]:
        raise SystemExit(f"WRONG answer {status} {len(got)} {text[:600]}")
    return took


def reads(name, red, sets, points=30_000):
    server = Server(red, f"{name}-{sets}")
    server.must("CREATE TIMESERIES people")
    for first in range(0, points, 1000):
        server.must(rows(range(first, first + 1000), sets))
    turn = 0
    for state in ("before a save", "after a save", "after a restart"):
        if state == "after a save":
            status, text = server.send("/checkpoint", {})
            assert status == 200, text
        if state == "after a restart":
            server.stop()
            server.start()
        times = []
        for _ in range(3):
            turn += 1
            times.append(ask(server, points, turn))
            if times[-1] is None:
                break
        print(f"READ {name:6} sets={sets:6} {state:16}", *(f"{t:.0f} ms" if t else f"no answer in {GIVE_UP} s" for t in times), flush=True)
    server.stop()


def writes(name, red):
    server = Server(red, name + "-writes")
    server.must("CREATE TIMESERIES people")
    have = 0
    for level in (100, 3_000, 17_000):
        while have < level:
            size = min(1000, level - have)
            server.must(rows(range(have, have + size), 10**9))
            have += size
        times = []
        for _ in range(5):
            began = time.time()
            server.must(rows(range(have, have + 100), 10**9))
            times.append((time.time() - began) * 10)
            have += 100
        times.sort()
        print(f"WRITE {name:6} {level:6} sets there: {times[2]:.3f} ms for a new set ({times[0]:.3f} to {times[4]:.3f})", flush=True)
    log = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(server.folder) for f in fs)
    print(f"SIZE {name} {have} sets, {log / 1e6:.0f} MB in the folder", flush=True)
    server.stop()


def main():
  for name, red in PROGRAMS.items():
    print("PROGRAM", name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip(), flush=True)
  for name, red in reversed(PROGRAMS.items()):
    writes(name, red)
    for sets in (10, 300, 3000) + ((20_000,) if name == "after" else ()):
        reads(name, red, sets)
  print("END")


if __name__ == "__main__":
    main()
