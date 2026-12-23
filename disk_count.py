"""Does write_bytes of /proc count what reaches the disk? 3,000 times 500 bytes at the end of a file of 64 MB, each with fdatasync."""
import os, re
print("kernel", os.uname().release)
def disk(): return sum(int(l.split()[9]) * 512 for l in open("/proc/diskstats") if re.fullmatch(r"sd[a-z]+|nvme\d+n\d+|vd[a-z]", l.split()[2]))
def own(): return int(re.search(r"^write_bytes: (\d+)", open("/proc/self/io").read(), re.M)[1])
f = os.open("disk.bin", os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644); os.write(f, b"x" * (64 << 20)); os.fsync(f); os.sync()
a, b = own(), disk()
for i in range(3000): os.write(f, b"y" * 500); os.fdatasync(f)
print(f"COUNT per write of 500 bytes: write_bytes {(own() - a) / 3000 / 1e3:.1f} KB, disk {(disk() - b) / 3000 / 1e3:.1f} KB")
