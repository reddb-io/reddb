---
"@reddb-io/cli": patch
---

Fix P0 cluster SIGKILL mirror linearizability regression in `handle_replicate_range_stream_batch`: enforce `range_install_incomplete` -> `SnapshotInstall::NeedsReset` before admitting live `ReplicateRangeStream` frames onto a restarting mirror, enforce per-mirror monotonic `(state.last_epoch, state.last_term)` authority fencing, enter `LocalExecGuard`, hold canonical `(collection, range_id)` `mirror.state` guards across `apply_range_batch_staged` and the coalesced `DeferredFsyncScope` `fdatasync`, and retain applied WAL synchronously in LSN order before emitting durable stream ACKs.
