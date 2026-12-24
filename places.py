"""What was written: by file, by kind of page, and how often the same page between two cuts of the log."""
import collections, re
import sys
unhex = lambda t: bytes.fromhex(t.replace(chr(92) + "x", "")).decode("latin1") if t.startswith(chr(92) + "x") else t
a = dict(l.split(": ") for l in open("io0") if ": " in l); b = dict(l.split(": ") for l in open("io1") if ": " in l)
print("PLACES by /proc: written MB", (int(b["write_bytes"]) - int(a["write_bytes"])) / 1e6, "wchar MB", (int(b["wchar"]) - int(a["wchar"])) / 1e6, "cancelled MB", (int(b["cancelled_write_bytes"]) - int(a["cancelled_write_bytes"])) / 1e6, "syscalls", int(b["syscw"]) - int(a["syscw"]))
open_ = {}; pos = {}; calls = collections.Counter(); size = collections.Counter(); kinds = collections.Counter(); times = collections.Counter(); perpage = collections.Counter(); rounds = []; syncs = collections.Counter(); runs = collections.Counter(); biggest = collections.Counter()
KIND = {0: "free", 1: "leaf", 2: "interior", 3: "overflow", 5: "freelist", 6: "header"}
def handle(tid, name, args, ret):
    m = re.match(r"(\d+)<([^>]*)>", args); f = unhex(m[2]).split("/")[-1] if m else "?"; fd = m[1] if m else "?"
    r = int(ret) if re.match(r"-?\d+$", ret) else 0
    if name == "lseek": pos[fd] = r; return
    calls[name, f] += 1
    if "sync" in name: syncs[f] += 1; return
    if "write" in name or name in ("copy_file_range", "sendfile"):
        size[name, f] += r; biggest[f] = max(biggest[f], r)
        if name.startswith("pwrite"): at = int(re.findall(r"(\d+)\s*$", args)[0]) if re.findall(r"(\d+)\s*$", args) else None
        else: at = pos.get(fd); pos[fd] = (at + r) if at is not None else None
        if f == "data.rdb" and at is not None and r >= 16384:
            runs[r // 16384] += 1; byte = args.split('"')[1].replace(chr(92) + "x", "")[:2] if '"' in args else ""; k = KIND.get(int(byte, 16), "?" + byte) if byte else "?"
            kinds[k] += r // 16384
            for p in range(at // 16384, (at + r) // 16384): perpage[p] += 1
    if name == "ftruncate" and "uwal" in f:
        if perpage: rounds.append((sum(perpage.values()), len(perpage), max(perpage.values())))
        perpage.clear()
for l in open("strace.txt", errors="replace"):
    m = re.match(r"(\d+)\s+[\d.]+ (.*)", l)
    if not m: continue
    tid, s = m[1], m[2]
    if s.endswith("<unfinished ...>"): open_[tid] = s[:-len("<unfinished ...>")]; continue
    r = re.match(r"<\.\.\. (\w+) resumed>(.*)", s)
    if r: s = open_.pop(tid, "") + r[2]
    c = re.match(r"(\w+)\((.*)\)\s+= (\S+)(?: .*)?(?:<([\d.]+)>)?$", s)
    if c: handle(tid, c[1], c[2], c[3])
for k, n in calls.most_common(25): print("CALLS", *k, n, "MB", round(size[k] / 1e6, 1))
print("KINDS (first page of each write)", dict(kinds)); print("RUNS pages per write", runs.most_common(12)); print("ROUNDS (writes, different pages, most often) between two log cuts", rounds); print("OPEN round", sum(perpage.values()), len(perpage)); print("BIGGEST", dict(biggest))
