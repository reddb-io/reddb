---
"@reddb-io/cli": patch
---

Eliminate self-healing mirror backfill livelock under continuous live writes by shipping contiguous local WAL deltas `(snapshot_lsn..=cur_lsn]` atomically onto the target's ordered FIFO shipper channel before joint-write cutover (`replace_hot_mirror`).
