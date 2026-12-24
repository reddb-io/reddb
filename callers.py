"""perf script -F comm,ip,sym,dso --no-inline | callers.py   Who causes the copies, hashes, checksums and kernel time of the checkpoint worker?"""
import collections, re, sys
def short(s):
    s = re.sub(r"\+0x[0-9a-f]+$", "", s); s = re.sub(r"::h[0-9a-f]{16}$", "", s); s = re.sub(r"<([^<>]|<[^<>]*>)*>", "", s); return "::".join(s.split("::")[-2:])[:60]
total = 0; kinds = collections.Counter(); phases = collections.Counter(); who = collections.Counter(); top = collections.Counter(); comm = ""; stack = []
SKIP = ("clone", "to_vec", "copy", "memcpy", "call_once", "drop_in_place", "from_iter", "write_checksum")
def done():
    global total
    if not stack or not comm.startswith("reddb-first"): return
    total += 1; sym, dso = stack[0]
    kind = "copy/fill (libc)" if "libc" in dso else "kernel" if "kernel" in dso or dso == "[unknown]" else "blake3" if "blake3" in sym else "crc32" if "crc32" in sym else "allocator" if re.search(r"\bmi_|_mi_", sym) else "other"
    kinds[kind] += 1
    names = " ".join(s for s, _ in stack); phase = "postings" if "PostingPlan" in names else "data" if "apply_sparse_checkpoint_tree_with" in names else "delta, rest" if "sparse_cold_row_tree" in names else "other"
    phases[(phase, kind)] += 1; phases[(phase, "ALL")] += 1
    red = [short(s) for s, d in stack if "libc" not in d and "kernel" not in d and "unknown" not in d and "blake3" not in s and "crc32" not in s and not any(x in s.lower() for x in SKIP)]
    who[(phase[:5] + " " + kind, " <- ".join(dict.fromkeys(red[:6])))] += 1
    for s in set(red): top[s] += 1
for l in sys.stdin:
    if not l.strip(): done(); stack = []; comm = ""; continue
    if not l[0].isspace(): comm = l.strip(); continue
    m = re.match(r"\s+[0-9a-f]+ (.*) \((.*)\)\s*$", l)
    if m: stack.append((m[1], m[2]))
done(); print("samples of the worker:", total)
for k, n in kinds.most_common(): print(f"KIND {n / total * 100:5.1f}%  {k}")
for (p, k), n in sorted(phases.items()): print(f"PHASE {n / total * 100:5.1f}%  {p:12} {k}")
for (k, w), n in who.most_common(90): print(f"WHO {n / total * 100:5.1f}%  {k:22} {w}")
for w, n in top.most_common(70): print(f"IN {n / total * 100:5.1f}%  {w}")
