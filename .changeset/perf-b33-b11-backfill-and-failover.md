---
"@reddb-io/cli": patch
---

Harden Sharded Cluster hot-mirror backfill (`B-33`), automatic failover timing (`B-11`), and dynamic Linux PGO builds: use `MIRROR_DELIVERY_TIMEOUT` (30s) on cutover and position-based WAL-apply RPCs instead of the 5s foreground RPC timeout, add a 4-round unlocked pre-cutover WAL-delta convergence loop inside `replace_hot_mirror` so concurrent writes converge cleanly before the locked cutover without discarding completed snapshots, raise `RecoveryWal` retention ceilings to `16,384` records / `16 MiB`, charge heartbeat/election work against `tick` in `run_supervisor_loop` for all `ShardedCluster` nodes to eliminate election overshoot and dead-peer heartbeat drift, and ensure `llvm-tools-preview` is installed on the active `rust-toolchain.toml` sysroot before merging dynamic Linux PGO profiles in `release.yml`.
