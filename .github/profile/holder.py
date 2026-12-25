"""What a checkpoint does beside its preparation, from `perf script` on stdin."""
import collections, re, sys

short = lambda s: re.sub(r"::h[0-9a-f]{16}$", "", s)
WHO = "checkpoint_local_with_options"
total = 0
inclusive, own = collections.Counter(), collections.Counter()
stack, comm = [], ""


def finish():
    global total
    if stack and any(WHO in name for name in stack) and not any("prepare_sparse_cold_delta" in name for name in stack):
        total += 1
        own[short(stack[0])[:120]] += 1
        inclusive.update({short(name)[:120] for name in stack})


for line in sys.stdin:
    line = line.rstrip("\n")
    if not line.strip():
        finish()
        stack, comm = [], ""
    elif line[0] in " \t" and comm:
        match = re.match(r"\s+[0-9a-f]+ (.*?)(?:\+0x[0-9a-f]+)? \([^()]*\)$", line)
        if match:
            stack.append(match[1])
    else:
        comm = line.strip()
finish()
print(f"HOLDER_SAMPLES {total}")
for title, table, size in [("INCLUSIVE", inclusive, 70), ("OWN", own, 35)]:
    for name, n in table.most_common(size):
        print(f"{title} {100 * n / max(total, 1):5.1f}% {name}")
