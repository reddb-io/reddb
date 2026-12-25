"""compare.py CLIENT NAME=PROGRAM...   B-891: the mixed load, writes and one client with two programs, turn about. Linux; loopback, made-up data."""
import os, sys
client, programs = sys.argv[1], [a.split("=", 1) for a in sys.argv[2:]]
sys.argv = ["b891.py", programs[0][1], client, "1"]
import b891
CASES = [("mix", b891.MIX, 48), ("writes", "0,60,40", 48), ("writes", "0,60,40", 8), ("mix", b891.MIX, 1), ("writes", "0,60,40", 1)]
found = {}
for turn in range(8):
    for name, path in programs if turn % 2 == 0 else programs[::-1]:
        for what, mix, clients in CASES:
            b891.red = os.path.abspath(path); r = b891.run((what, "1-3", clients, mix, {}, []))
            found.setdefault((what, clients, name), []).append(r); print(turn, name, what, clients, r["per_s"], r["read_ms"], r["update_ms"], r["insert_ms"], r["cpu_us_op"], r["switches_op"], flush=True)
mid = lambda v: sorted(v)[len(v) // 2]
print("\n| load | clients | program | per s | lowest and highest | read p50/p99 | update p50/p99 | insert p50/p99 | CPU us per op | switches per op |\n|---|---|---|---|---|---|---|---|---|---|")
for (what, clients, name), v in sorted(found.items()):
    two = lambda k: "/".join(str(mid([x[k][i] for x in v])) for i in (0, 1)); all_ = [x["per_s"] for x in v]
    print(f"| {what} | {clients} | {name} | {mid(all_)} | {min(all_)}-{max(all_)} | {two('read_ms')} | {two('update_ms')} | {two('insert_ms')} | {mid([x['cpu_us_op'] for x in v])} | {mid([x['switches_op'] for x in v])} |")
print("END")
