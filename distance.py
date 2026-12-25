"""distance.py TIMES MEMORY_PER_ROW   For a measurement only: how many changed rows a checkpoint by volume is planned for."""
import sys
times, per_row = sys.argv[1:3]
def change(path, old, new):
    s = open(path, newline="").read(); assert s.count(old) == 1, (path, old, s.count(old)); open(path, "w", newline="").write(s.replace(old, new))
change("crates/reddb-engine/src/storage/segment.rs", "pub const CHECKPOINT_MUTATIONS_MAX: usize = 8 * CHECKPOINT_ROWS_PLANNED;", f"pub const CHECKPOINT_MUTATIONS_MAX: usize = {times} * CHECKPOINT_ROWS_PLANNED;")
d = "crates/reddb-server/src/storage/unified/store/checkpoint_delta.rs"
change(d, ".is_some_and(|&bytes| bytes >= OFF_LOCK_DELTA_TRIGGER_BYTES as u64);", ".is_some_and(|&bytes| bytes >= (resident_limit.unwrap_or(0) / 16).max(OFF_LOCK_DELTA_TRIGGER_BYTES as u64));")
change(d, "const MEMORY_PER_ROW: u64 = 16 * 1024;", f"const MEMORY_PER_ROW: u64 = {per_row} * 1024;")
change(d, "let bytes = (limit.unwrap_or(0) / 16).clamp(32 * MIB, 128 * MIB) as usize;", "let bytes = (limit.unwrap_or(0) / 8).clamp(32 * MIB, 512 * MIB) as usize;")
