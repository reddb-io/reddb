---
"@reddb-io/cli": patch
---

Add lock-free cache-line-padded EWMA `BurstLingerPredictor` across embedded and paged WAL group commit (0 µs linger for lone writers, bounded sector/width coalescing during concurrent bursts), default single-device `AutoTuningPlan::wal_lanes` to 1 (+32% throughput / -31% disk wIO on single NVMe mounts while keeping `REDDB_WAL_LANES=2..4` opt-in), and introduce opt-in Redis-style bounded delayed durability (`ASYNC_WINDOW(ms)` / `everysec`) with explicit ring backpressure via `RedDBOptions`, `REDDB_DURABILITY`, live `SET CONFIG durability.mode`, and per-collection `CREATE TABLE ... WITH (durability = 'async_window(ms)')`.
