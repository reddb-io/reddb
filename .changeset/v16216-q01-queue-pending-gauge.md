---
"@reddb-io/cli": patch
---

Fix `queue_pending_gauge` Prometheus metrics exposition (`pending_counts_by_group`) to scan both `queue_pending_lc` and legacy `queue_pending` rows across resident and paged `red.queue.meta` storage, deduplicate overlapping message entries, skip MVCC tombstones, remove the unused `save_queue_pending` writer, and strictly assert live/paged `READ -> 1 -> ACK -> 0` transitions in queue lifecycle telemetry tests.
