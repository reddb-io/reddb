import re, collections
n = collections.Counter(); b = collections.Counter(); t = collections.Counter()
for l in open("strace.txt", errors="replace"):
    m = re.search(r"\b(pwrite64|pwritev2?|writev?|fsync|fdatasync|sync_file_range|fallocate|ftruncate)\(\d+<([^>]*)>.*= (-?\d+)(?: .*)?<([\d.]+)>", l)
    if m:
        k = (m[1], m[2].split("/")[-1][:40]); n[k] += 1; t[k] += float(m[4]); b[k] += int(m[3]) if "write" in m[1] else 0
for k in sorted(n, key=lambda k: -t[k])[:20]: print("IO", *k, "calls", n[k], "MB", round(b[k] / 1e6, 1), "s", round(t[k], 2))
