"""Shared part of every speed script. A command that is refused ends the script: nothing here prints an error and goes on.
A save of RedDB counts only when POST /checkpoint answered 200. RedDB has no SQL command CHECKPOINT."""
import os, re, subprocess, threading, time, urllib.error, urllib.request
import psycopg2

def cursor(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="reddb", dbname="reddb"); c.autocommit = True
    return c.cursor()

def one(port, sql):
    cur = cursor(port); cur.execute(sql); value = cur.fetchone()[0]; cur.connection.close(); return int(value)

def save(port, postgresql=False):
    """Seconds of one confirmed save. `port` is the one for SQL; HTTP is the next."""
    start = time.monotonic()
    if postgresql:
        cur = cursor(port); cur.execute("CHECKPOINT"); cur.connection.close()
    else:
        request = urllib.request.Request(f"http://127.0.0.1:{port + 1}/checkpoint", data=b"{}", method="POST", headers={"Content-Type": "application/json"})
        while True:
            try:
                with urllib.request.urlopen(request, timeout=600) as answer:
                    if answer.status != 200: raise SystemExit(f"FAILED save: {answer.status} {answer.read()[:300]}")
                break
            except urllib.error.HTTPError as error:
                # The request ends after 30 s with 503 while the save goes on. Only a later 200 counts.
                text = error.read()[:300]
                if error.code != 503 or time.monotonic() - start > 600: raise SystemExit(f"FAILED save: {error.code} {text}")
                print(f"  a save takes longer than the request: {error.code} after {time.monotonic() - start:.0f} s, {text}", flush=True); time.sleep(1)
    return time.monotonic() - start

class Saves(threading.Thread):
    """Saves a RedDB at these seconds of a window. `finish` fails when one of them did."""
    def __init__(self, port, at):
        super().__init__(daemon=True); self.port, self.at, self.times, self.error = port, at, [], None
    def run(self):
        start = time.monotonic()
        try:
            for second in self.at:
                time.sleep(max(0, start + second - time.monotonic())); self.times.append(save(self.port))
        except BaseException as error: self.error = error
    def finish(self):
        self.join()
        if self.error or len(self.times) != len(self.at): raise SystemExit(f"FAILED save in the window: {self.error}")
        return self.times

def start_red(red, folder, port, log):
    out = open(log, "wb")
    p = subprocess.Popen([os.path.abspath(red), "server", "--path", f"{folder}/data.rdb", "--bounded-disk-residency", "--no-log-file", "--pg-bind", f"127.0.0.1:{port}", "--http-bind", f"127.0.0.1:{port + 1}"], stdout=out, stderr=out)
    wait(port, p); return p

def wait(port, p):
    for _ in range(9000):
        if p.poll() is not None: raise SystemExit(f"FAILED: the server on {port} ended with {p.returncode}")
        try: cursor(port).connection.close(); return
        except psycopg2.Error: time.sleep(0.1)
    raise SystemExit(f"FAILED: no server on {port}")

def pgbench(program, folder, port, clients, seconds, script):
    """(finished transactions, per second, sorted waits in us). Ends the script when a client was refused anything."""
    open(f"{folder}/script.sql", "w").write(script)
    r = subprocess.run([program, "-n", "-M", "simple", "-h", "127.0.0.1", "-p", str(port), "-U", "reddb", "-c", str(clients), "-j", str(min(clients, 2)), "-T", str(seconds), "-l", f"--log-prefix={folder}/waits", "-f", f"{folder}/script.sql", "reddb"], capture_output=True, text=True, timeout=seconds + 600)
    if r.returncode or "failed transactions: 0 (" not in r.stdout: raise SystemExit(f"FAILED pgbench: {r.stdout[-600:]} {r.stderr[-600:]}")
    done = int(re.search(r"transactions actually processed: (\d+)", r.stdout)[1]); waits = []
    for f in os.listdir(folder):
        if f.startswith("waits."): waits += [int(line.split()[2]) for line in open(f"{folder}/{f}")]; os.remove(f"{folder}/{f}")
    if len(waits) != done or not done: raise SystemExit(f"FAILED pgbench: {done} transactions, {len(waits)} waits")
    return done, float(re.search(r"tps = ([\d.]+)", r.stdout)[1]), sorted(waits)
