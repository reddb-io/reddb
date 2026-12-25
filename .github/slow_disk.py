# Lets every start of the server measure a slow disk.
p = "crates/reddb-file/src/fs_probe.rs"
s = open(p, newline="").read()
for old, new in [
    ("let median_us = samples[1];", "let median_us = samples[1].max(6_000);"),
    ("            blk.is_nvme,", "            false,"),
]:
    assert s.count(old) == 1, old
    s = s.replace(old, new)
open(p, "w", newline="").write(s)
