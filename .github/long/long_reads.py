"""Which long reads fall into a checkpoint? Not for main."""
import re, sys
from datetime import datetime, timezone
name, out, log = sys.argv[1:4]
text = open(out, encoding='utf-8', errors='replace').read()
at = lambda s: datetime.fromisoformat(s[:26].rstrip('Z')).replace(tzinfo=timezone.utc).timestamp()*1e6
start, end = (int(re.search(w+r' (\d+)', text)[1]) for w in ('START', 'END'))
held, phases = [], []
for line in open(log, encoding='utf-8', errors='replace'):
    m = re.match(r'(\S+Z)', line)
    if not m:
        continue
    t = at(m[1])
    if 'checkpoint held writers' in line:
        ms = int(re.search(r'held_ms=(\d+)', line)[1])
        parts = {k: int(v) for k, v in re.findall(r'(\w+)_ms=(\d+)', line) if k != 'held' and int(v)}
        held.append((t-(ms+1)*1000, t, ms, parts))
    elif 'checkpoint phase ended' in line:
        ms = int(re.search(r'elapsed_ms=(\d+)', line)[1])
        phases.append((t-(ms+1)*1000, t, re.search(r'phase="?(\w+)', line)[1], ms))
seen = [h for h in held if start <= h[1] <= end]
load = re.search(r'LOAD (.*)', text)[1]
read = re.search(r'TIMES read (.*)', text)[1]
print(f'RESULT {name} | {load} | read {read} | {len(seen)} checkpoints, lock held ms: {sorted((h[2] for h in seen), reverse=True)[:8]}')
long = sorted(([int(x) for x in line.split()[1:]] for line in text.splitlines() if line.startswith('LONG')), key=lambda x: -x[1])
def share(r, spans):
    a, b = r[0]-r[1], r[0]
    return max((min(b, s[1])-max(a, s[0]) for s in spans), default=0)/r[1]
groups = {}
for r in long:
    where = 'lock held by a checkpoint' if share(r, held) > .3 else 'other part of a checkpoint' if share(r, phases) > .3 else 'no checkpoint'
    g = groups.setdefault(where, [0, 0, 0, 0, 0])
    for i, v in enumerate((1, r[1], r[2], r[3], r[1]-r[2]-r[3])):
        g[i] += v
for k, (n, took, on, wait, rest) in groups.items():
    print(f'GROUP {name} | {k}: {n} reads of 10 ms or more | mean {took/n/1000:.1f} ms = {on/n/1000:.1f} on a processor + {wait/n/1000:.1f} waiting for one + {rest/n/1000:.1f} other')
for r in long[:6]:
    inside = sorted({f'{p[2]} {p[3]}' for p in phases if min(r[0], p[1])-max(r[0]-r[1], p[0]) > .3*r[1]})
    print(f'READ {name} | {r[1]/1000:.1f} ms: processor {r[2]/1000:.1f}, waiting for one {r[3]/1000:.1f}, other {(r[1]-r[2]-r[3])/1000:.1f} | {", ".join(inside) or "-"}')
for h in sorted(seen, key=lambda h: -h[2])[:2]:
    print(f'HELD {name} | {h[2]} ms: {h[3]}')
