---
"@reddb-io/cli": patch
---

Eliminate `1P+2R` synchronous replication stream stalls (`B-39`) and cluster surviving-mirror recovery checkpoint pauses (`B-37` Part 2):
- **`B-39` (`1P+2R` `ack_n` wave coalescing & zero-stall `StreamWalBidi`):**
  - Remove the `tokio::time::timeout(150 µs)` timer-wheel loop in `StreamWalBidi` (which stalled concurrent 8w waves by 1–2 ms on Tokio's 1 ms wheel), replacing it with a zero-timer cooperative yield and O(1) incremental `take_wal_stream_chunk` length accounting.
  - Offload `StreamWalBidi` inline ACK WAL/spool pruning fire-and-forget behind a single-flight atomic gate (`try_begin_background_prune`) with cached prune env vars and a lock-free stride gate so 30–60 ms `logical.wal` rewrites never block inline binary ACKs (`p99` spikes eliminated).
  - Track active `CommitWaiter` `ack_n` writers lock-free (`0 µs` overhead for 1w serial & Standalone/Cluster) to coalesce concurrent Primary `.rdb` WAL writers into shared `<= 200 µs` / 4 KiB sector waves, and fuse same-wave sibling outboxes into one `wal_buffer` publish -> one `StreamWalBidi` frame.
  - Upgrade replica `wal_stage.bin` to `4 MiB` preallocation with Linux `O_DSYNC` `pwrite` (`write_all_at` gated on `FsProfile::fua_write_through_safe`) and amortize duplicate primary projection syncs to `2,048` records.
- **`B-37` Part 2 (cluster-wide degraded-range checkpoint deferral):**
  - Add non-blocking `LiveClusterCoordinator::catalog_has_degraded_ranges()` (capped by admitted non-witness data peers so 1-node/2-node clusters never falsely trigger) and wire it into `checkpoint_recovery_pending()` and `ClusterCheckpointWindow` so surviving hot mirrors, owners, and recovering receivers defer `RowCap`/`RepairRowCap`/`LargeDelta`/`AgeCap` while any range is below desired RF, while keeping hard `WalCap` (`256 MiB`) and critical OOM pressure checkpoints immediate.
