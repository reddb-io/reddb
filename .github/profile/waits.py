"""Where the client threads wait, from `perf script` of sched_switch on stdin.

Usage: waits.py <thread name prefix> <rows>
"""
import collections, re, sys

prefix, rows = sys.argv[1], int(sys.argv[2])
short = lambda s: re.sub(r"::h[0-9a-f]{16}$", "", s)
plumbing = re.compile(
    r"parking_lot|lock_api|futex|syscall|sched|std::sys|std::sync|core::|do_|entry_|x64_|__|pthread|condvar|Condvar"
)
left = {}
waits, inclusive, times = collections.Counter(), collections.Counter(), collections.Counter()
head, stack = None, []


def finish():
    if not head:
        return
    match = re.match(r"(.*?)\s+(\d+)\s+(?:\[\d+\]\s+)?([\d.]+):", head)
    switch = re.search(
        r"prev_comm=(.*?) prev_pid=(\d+) prev_prio=\d+ prev_state=(\S+) ==> next_comm=(.*?) next_pid=(\d+)", head
    )
    if not match or not switch:
        return
    now = float(match[3])
    comm, out, state, _, into = switch.groups()
    if into in left:
        began, names = left.pop(into)
        spent = now - began
        own = next((name for name in names if not plumbing.search(name)), names[0] if names else "?")
        above = [name for name in names if "reddb" in name and not plumbing.search(name)][:3]
        waits[" < ".join(above) or own] += spent
        times[" < ".join(above) or own] += 1
        inclusive.update({name: spent for name in set(names)})
    if comm.startswith(prefix) and state[0] in "SD":
        left[out] = (now, [short(name)[:110] for name in stack])


for line in sys.stdin:
    line = line.rstrip("\n")
    if not line.strip():
        finish()
        head, stack = None, []
    elif line[0] in " \t" and head:
        match = re.match(r"\s+[0-9a-f]+ (.*?)(?:\+0x[0-9a-f]+)? \([^()]*\)$", line)
        if match:
            stack.append(match[1])
    else:
        head = line.strip()
finish()
total = sum(waits.values())
print(f"WAITED {total:.2f} s in all client threads, {total * 1e6 / rows:.1f} us per row")
for place, spent in waits.most_common(25):
    print(f"PLACE {100 * spent / max(total, 1e-9):5.1f}% {spent * 1e6 / rows:7.2f} us/row {times[place]:7d} times  {place}")
for name, spent in inclusive.most_common(60):
    print(f"UNDER {100 * spent / max(total, 1e-9):5.1f}% {name}")
