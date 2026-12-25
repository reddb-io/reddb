"""parts.py ONE OTHER: the C parts of a program (TLS, compression, checksums).

ONE writes rows with short, long, compressible and random texts over HTTPS and
is killed after a checkpoint. OTHER opens the same file and must give the same
rows over HTTPS, change some, and ONE must read those. Then both change places."""
import hashlib, json, os, random, shutil, signal, ssl, subprocess, sys, time, urllib.request

PORT, WORK = 16200, os.path.abspath("parts")
CONTEXT = ssl._create_unverified_context()


def ask(sql, compressed=False):
    request = urllib.request.Request(f"https://127.0.0.1:{PORT + 1}/query", json.dumps({"query": sql}).encode(),
                                     {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=120, context=CONTEXT) as answer:
        found = json.loads(answer.read())
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {str(found)[:500]}")
    return [r["values"] for r in found["result"]["records"]]


def start(program):
    log = open(WORK + "/log", "ab")
    process = subprocess.Popen([program, "server", "--no-auth", f"--path={WORK}/a.rdb",
                                "--http-bind", f"127.0.0.1:{PORT}", "--http-tls-bind", f"127.0.0.1:{PORT + 1}",
                                "--http-tls-cert", WORK + "/cert.pem", "--http-tls-key", WORK + "/key.pem"],
                               stdout=log, stderr=log, cwd=WORK)
    for _ in range(300):
        if process.poll() is not None:
            break
        try:
            ask("SELECT 1 AS one")
            return process
        except OSError:
            time.sleep(.1)
    raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-2000:])


def text(i):
    r = random.Random(i)
    size = r.choice([0, 1, 3, 7, 15, 16, 31, 33, 64, 90, 127, 129, 250, 1000, 5000, 70_000 if i % 40 == 0 else 300])
    if i % 2:
        return "".join(r.choices("abcdefghijklmnopqrstuvwxyz0123456789", k=size))
    return ("row %d of a text that repeats, " % i * (size // 20 + 1))[:size]


def check(program, wanted, what):
    found = {int(r["id"]): r["txt"] for r in ask("SELECT id, txt FROM t")}
    if found != wanted:
        wrong = [i for i in wanted if found.get(i) != wanted[i]]
        raise SystemExit(f"WRONG {what}: {len(found)} of {len(wanted)} rows, first {wrong[:5]}")
    digest = hashlib.sha256(json.dumps(sorted(found.items())).encode()).hexdigest()
    print(f"right: {os.path.basename(program)}, {what}, {len(found)} rows, {digest[:16]}", flush=True)


def main(one, other):
    shutil.rmtree(WORK, True)
    os.makedirs(WORK)
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost",
                    "-keyout", WORK + "/key.pem", "-out", WORK + "/cert.pem"], check=True, capture_output=True)
    rows = {}
    process = start(one)
    ask("CREATE TABLE t (id INT PRIMARY KEY, txt TEXT)")
    for first in range(0, 6000, 200):
        part = {i: text(i) for i in range(first, first + 200)}
        ask("INSERT INTO t (id, txt) VALUES " + ",".join(f"({i}, '{t}')" for i, t in part.items()))
        rows.update(part)
    check(one, rows, "written and read")
    for turn, program in enumerate([other, one, other]):
        request = urllib.request.Request(f"https://127.0.0.1:{PORT + 1}/checkpoint", b"", method="POST")
        urllib.request.urlopen(request, timeout=300, context=CONTEXT).read()
        process.send_signal(signal.SIGKILL)
        process.wait()
        process = start(program)
        check(program, rows, f"after restart {turn + 1}")
        for i in range(turn, 6000, 97):
            rows[i] = text(i + 100_000 * (turn + 1))
            ask(f"UPDATE t SET txt = '{rows[i]}' WHERE id = {i}")
        check(program, rows, f"changed {turn + 1}")
    process.kill()
    process.wait()


main(sys.argv[1], sys.argv[2])
main(sys.argv[2], sys.argv[1])
print("END")
