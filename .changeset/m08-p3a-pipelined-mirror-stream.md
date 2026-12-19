---
"@reddb-io/cli": patch
---

Replace serial 1-in-flight per-range hot-mirror unary RPCs with a persistent pipelined bidirectional `ReplicateRangeStream` multiplexed per peer (up to 64 in-flight frames, automatic unary fallback for rolling upgrades), raise Tonic HTTP/2 connection/stream windows to 16 MiB / 4 MiB, coalesce multi-range mirror stream drains into a single `.rdb` WAL `fdatasync` via `DeferredFsyncScope`, and defer `retain_applied_wal` until after sending durable mirror ACKs.
