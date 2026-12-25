"""Stacks per second: <second> <thread> <count> <frames from the outermost, separated by ;>"""
import collections, re, subprocess, sys, time
out = collections.Counter()
p = subprocess.Popen(["perf", "script", "-i", sys.argv[1], "-F", "comm,tid,time,ip,sym"], stdout=subprocess.PIPE, text=True, errors="replace")
key, frames = None, []
for line in p.stdout:
    if not line.strip():
        if key:
            out[(*key, ";".join(reversed(frames)))] += 1
        key, frames = None, []
    elif not line[0].isspace() or key is None:
        m = re.match(r"\s*(.+?)\s+(\d+)\s+(\d+)\.\d+:", line)
        key = (time.strftime("%H:%M:%S", time.gmtime(int(m[3]))), m[1].replace(" ", "_")) if m else ("?", "?")
    else:
        name = line.split(None, 1)[1].strip() if len(line.split(None, 1)) > 1 else "?"
        name = re.sub(r"::h[0-9a-f]{16}$", "", name)
        frames.append(re.sub(r"<[^<>]*>|\s", "", re.sub(r"<[^<>]*>", "", name))[-110:])
for (second, thread, stack), n in sorted(out.items()):
    print(second, thread, n, stack)
