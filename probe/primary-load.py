"""primary-load.py CLIENT NAME=PROGRAM...   B-880: the mixed load on a single server and on a primary without replicas. Linux; loopback, made-up data."""
import os, sys, time
client, programs = sys.argv[1], [a.split("=", 1) for a in sys.argv[2:]]
sys.argv = ["b891.py", programs[0][1], client, "1"]
import b891
print("| program | role | mix | clients | per s | server CPUs | read p50/p99 | update p50/p99 | insert p50/p99 | memory, MB |\n|---|---|---|---|---|---|---|---|---|---|", flush=True)
for turn in range(3):
    for name, path in programs if turn % 2 == 0 else programs[::-1]:
        for role in ("single", "primary"):
            for what, mix, clients in (("mix", b891.MIX, 48), ("mix", b891.MIX, 1), ("reads", "100,0,0", 48), ("writes", "0,60,40", 48)):
                b891.red = os.path.abspath(path); kept = []; r = b891.run((what, "1-3", clients, mix, {}, ["--role", "primary"] if role == "primary" else []), 8, lambda pid: (time.sleep(6), kept.append(next(int(l.split()[1]) // 1024 for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS")))))
                show = lambda k: "/".join(map(str, r[k])); print(f"| {name} | {role} | {what} | {clients} | {r['per_s']} | {r['server_cpus']} | {show('read_ms')} | {show('update_ms')} | {show('insert_ms')} | {kept[0]} |", flush=True)
print("END")
