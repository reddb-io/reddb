"""Every 0.1 s: which threads of a server are not idle, and where in the kernel."""
import collections, os, sys, time
P = f"/proc/{sys.argv[1]}/task"
def read(p):
    try: return open(p).read().strip()
    except OSError: return ""
while True:
    now = time.time(); c = collections.Counter()
    for t in os.listdir(P):
        s = read(f"{P}/{t}/stat").rsplit(")", 1)[-1].split()
        if not s: continue
        w = read(f"{P}/{t}/wchan")
        if s[0] == "S" and ("futex" in w or "poll" in w or "nanosleep" in w or "accept" in w or "wait_woken" in w): continue
        c[f"{read(f'{P}/{t}/comm')}:{s[0]}:{w}"] += 1
    print(round(now, 2), dict(c), flush=True)
    time.sleep(max(0, now + .1 - time.time()))
