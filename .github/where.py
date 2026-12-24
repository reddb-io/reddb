"""where.py NAME PROGRAM OBJECTS: which functions the samples of perf-NAME.data are in.

The programs have no symbols. The memory functions are found by their bytes,
which are taken from the C library that such a program is linked with."""
import collections, glob, os, subprocess, sys

name, program, objects = sys.argv[1:]
code = open(program, "rb").read()
maps = []
for line in open(f"maps-{name}.txt"):
    part = line.split()
    if "x" in part[1]:
        low, high = (int(v, 16) for v in part[0].split("-"))
        maps.append((low, high, int(part[2], 16), part[5] if len(part) > 5 else "?"))
known = []
for path in sorted(glob.glob(objects + "/*.o")):
    subprocess.run(["objcopy", "-O", "binary", "-j", ".text", path, "text.bin"], check=True)
    text = open("text.bin", "rb").read()
    at = code.find(text) if len(text) > 8 else -1
    print(f"  {os.path.basename(path):12}{len(text):6} bytes, " + (f"at {at:#x}, {code.count(text)} time(s)" if at >= 0 else "not found"))
    if at >= 0:
        known.append((at, at + len(text), os.path.basename(path)))
samples = subprocess.run(["sudo", "perf", "script", "-i", f"perf-{name}.data", "-F", "ip"],
                         capture_output=True, text=True).stdout.split()
where, hot = collections.Counter(), collections.Counter()
for ip in (int(s, 16) for s in samples):
    for low, high, offset, file in maps:
        if low <= ip < high:
            at = ip - low + offset
            if file == program:
                found = next((n for a, b, n in known if a <= at < b), None)
                where[found or "the program itself"] += 1
                if not found:
                    hot[at // 32 * 32] += 1
            else:
                where[os.path.basename(file)] += 1
            break
    else:
        where["the kernel" if ip >> 47 else "other"] += 1
total = sum(where.values())
print(f"PROFILE {name}: {total} samples")
for what, n in where.most_common(14):
    print(f"  {100 * n / total:5.1f}%  {what}")
print("  hottest other places: " + ", ".join(f"{at:#x} {100 * n / total:.1f}%" for at, n in hot.most_common(8)))
