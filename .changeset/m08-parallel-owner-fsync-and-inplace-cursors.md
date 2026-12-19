---
"@reddb-io/cli": patch
---

Overlap sharded-cluster owner local `WalDurableGrouped` `fdatasync` in parallel with outbound hot-mirror replication RPCs via a panic-safe `DeferredFsyncScope` (releasing `range_write_lock` before fsync so concurrent same-range writers coalesce into one owner fsync and one mirror RPC), and update single-row replication control/range-cursor entries in place to cut WAL and B-tree write amplification in half.
