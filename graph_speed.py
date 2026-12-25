"""usage: graph_speed.py ROUNDS before=PROGRAM after=PROGRAM again=PROGRAM   (again is a copy of after: the noise)"""
import re, statistics, subprocess, sys
sides = dict(a.split("=", 1) for a in sys.argv[2:]); seen = {}
for turn in range(int(sys.argv[1])):
    names = list(sides); names = names[turn % 3:] + names[:turn % 3]
    for name in names:
        out = subprocess.run([sides[name], "graph_update_tests::speed_in_memory", "--ignored", "--nocapture"], capture_output=True, text=True).stdout
        found = re.findall(r"SPEED (\d+) ([\d.]+)", out)
        if len(found) != 2: print(out[-2000:]); sys.exit(1)
        for clients, each in found: seen.setdefault((clients, name), []).append(float(each))
        print(turn, name, found, flush=True)
for clients in ("1", "8"):
    for name in sides:
        v = seen[clients, name]; print(f"RESULT {clients} clients, {name}: middle {statistics.median(v):.1f} us, {min(v):.1f} to {max(v):.1f}")
    for name in ("after", "again"):
        r = [100 * (b / a - 1) for a, b in zip(seen[clients, "before" if name == "after" else "after"], seen[clients, name])]
        print(f"RESULT {clients} clients, {'repair against before' if name == 'after' else 'noise, the same program twice'}: middle of the pairs {statistics.median(r):+.1f}%, middle half {statistics.quantiles(r, n=4)[0]:+.1f}% to {statistics.quantiles(r, n=4)[2]:+.1f}%")
print("RESULT done")
