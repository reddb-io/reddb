---
"@reddb-io/cli": patch
---

Accelerate post-checkpoint backed `GROUP BY` aggregates and cold mixed OLTP workloads (`B-35c`):
- Add leaf-batched zero-copy projected `GROUP BY` streaming directly over pinned `PageStore::with_read_page` leaves (skipping `RER2` expansion, `UnifiedEntity` decode, and untouched columns, with zero-alloc `&str` probing and `ORDER BY` support).
- Enable `FastParamUpdatePlan` on tables with unmodified single-column `Hash`/`BTree` secondary indexes, reuse PK lookup candidates when mutation generation is unchanged, and install cold updates via `SegmentManager::update_replacing_backed` (`4x -> 1x` cold B-tree lookup, `0` B-tree lookups under `vault_publication_lock`).
- Close two concurrent cold-mixed-OLTP visibility races discovered under stress testing: fence resident removal and `backing.removed` recording under `backing.write()` in `SegmentManager::delete` / `delete_batch_between_walks` to prevent dead MVCC predecessor resurrection during backed scans, and ensure `RuntimeHashIndex::unfenced_lookup` and `execute_fast_point_lookup_plan` never return stale empty misses when a concurrent update + MVCC vacuum retires a candidate mid-probe.
