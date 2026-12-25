"""look.py CASE...: the functions of the samples, by own time and with what they call."""
import collections, glob, gzip, json, re, sys

def load(case):
    counts, head = collections.Counter(), []
    for path in sorted(glob.glob(f"stacks-*-{case}.txt.gz")):
        lines = gzip.open(path, "rt").read().splitlines()
        head.append(json.loads(lines[0]))
        for line in lines[1:]:
            n, stack = line.split(" ", 1)
            counts[stack] += int(n)
    return counts, sum(h["cpu_us"] for h in head) / len(head)

def short(name):
    name = re.sub(r"::h[0-9a-f]{16}$", "", name)
    name = re.sub(r"<(?:[^<>]|<(?:[^<>]|<[^<>]*>)*>)*>", "<>", name) if len(name) > 110 else name
    return name[:120]

for case in sys.argv[1:]:
    counts, cpu = load(case)
    total = sum(counts.values())
    print(f"\n=== {case}: {cpu:.1f} us per write, {total} samples")
    threads, own, all_ = collections.Counter(), collections.Counter(), collections.Counter()
    for stack, n in counts.items():
        thread, *frames = stack.split(";")
        frames = [short(f) for f in frames] or ["?"]
        threads[thread] += n
        own[frames[-1]] += n
        for f in set(frames):
            all_[f] += n
    us = lambda n: f"{n / total * cpu:7.2f}"
    print("-- threads"); [print(us(n), t) for t, n in threads.most_common(12)]
    print("-- own time"); [print(us(n), f) for f, n in own.most_common(55)]
    print("-- with callees"); [print(us(n), f) for f, n in all_.most_common(230)]
