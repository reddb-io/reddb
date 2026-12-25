"""Hold so much memory that the machine is in use to the given share."""
import sys
import time

share = float(sys.argv[1])
held = []


def used():
    values = {}
    for line in open("/proc/meminfo"):
        name, rest = line.split(":")
        values[name] = int(rest.split()[0])
    return 1 - values["MemAvailable"] / values["MemTotal"], values["MemTotal"]


while True:
    now, total = used()
    if now < share - 0.005:
        size = min(256 << 20, int((share - now) * total * 1024))
        block = bytearray(size)
        block[::4096] = b"x" * len(block[::4096])
        held.append(block)
    elif now > share + 0.01 and held:
        held.pop()
        time.sleep(0.2)
    else:
        time.sleep(0.2)
