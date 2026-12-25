"""Names the frames of the snapshots and says what late reads wait for. Not for main."""
import re, subprocess, sys, collections
name, out, exe = sys.argv[1:4]
text = open(out, encoding='utf-8', errors='replace').read().splitlines()
base = next((int(l.split()[1], 16) for l in text if l.startswith('BASE')), None)
if base is None: sys.exit('no BASE')
stacks = [l.split() for l in text if l.startswith('STACK')]
snaps = [l.split() for l in text if l.startswith('SNAP')]
need = sorted({int(a, 16)-base-1 for s in stacks for a in s[3:] if 0 < int(a, 16)-base < 1 << 32})
names = {}
if need:
    p = subprocess.run(['addr2line', '-a', '-f', '-i', '-C', '-e', exe], input='\n'.join(hex(n) for n in need), capture_output=True, text=True).stdout.splitlines()
    cur = None; fn = None
    for l in p:
        if l.startswith('0x'): cur = int(l, 16); names[cur] = []; fn = None
        elif fn is None: fn = l
        else: names[cur].append((fn, l.split('/')[-1].split(' ')[0], l)); fn = None
def frames(s):
    r = []
    for a in s[3:]:
        for fn, where, full in names.get(int(a, 16)-base-1, []):
            if 'crates/' in full or 'parking_lot' in full or 'fdatasync' in fn: r.append(re.sub(r'::h[0-9a-f]{16}$|<|>|reddb_server::|storage::unified::|\{\{?closure\}?\}?(#\d+)?', '', fn)[-70:]+' '+where)
    return [f for f in r if 'stacks::' not in f and 'long_reads' not in f]
def short(f, n):
    lock = [x for x in f if re.search(r'parking_lot|raw_|rwlock|mutex|condvar', x)]
    own = [x for x in f if x not in lock]
    return (lock[-1].split(' ')[0].split('::')[-1]+' < ' if lock else '')+' < '.join(own[:n])
late = collections.Counter(); shown = 0
for s in snaps:
    at, since, who, threads = int(s[1]), int(s[2]), s[3], dict(t.split('=', 1) for t in s[4:])
    mine = {x[2]: x for x in stacks if at-100 <= int(x[1]) <= at+40_000}
    f = frames(mine[who]) if who in mine else ['?']
    late[short(f, 4)] += 1
    if shown < 7:
        shown += 1
        print(f'SNAP {name} | read late by {since/1000:.1f} ms, {threads.get(who)}: {short(f, 9)}')
        others = collections.Counter(threads.get(t, '?')[-1]+' '+short(frames(x), 5) for t, x in mine.items() if t != who)
        for k, n in others.most_common(14): print(f'   {n:3} {k}')
for k, n in late.most_common(12): print(f'LATE {name} | {n} of {len(snaps)}: {k}')
