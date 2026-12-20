---
"@reddb-io/cli": patch
---

Fix 3-node cluster `async_window` durability propagation and concurrent multi-range KV replication (`B-54` + `B-45b`):

- Broadcast `SET CONFIG durability.*` runtime updates across cluster peers (keeping non-durability settings node-local) and evaluate `effective_durability_mode()` dynamically on grouped WAL and keyed KV commit paths.
- Honor per-collection `async_window` durability on cluster hot-mirror batches accompanied by `red.cluster.range_cursor` updates while keeping standalone metadata cursor commits synchronous, and fix a `StoreCommitCoordinator::run_group_commit_loop` handoff-waiter wakeup stall on `next_leader_cond`.
- Trim `live_coordinator` hot-path contention (`RwLock` fast paths for `mirror_shippers` and `range_write_locks`, nested `range_lsn_counters`, and skipping redundant delete metadata lookups).
- Prevent cross-range CDC leakage of concurrently replaced/deleted entities from emitting payload-less `Insert`/`Update` records on `execute_local_range_write` (which previously wedged hot-mirror range streams under concurrent multi-range `KV INCR` / `TTL` workloads), use `store.try_get` / `try_get_metadata` for cold-checkpoint safety, and filter cross-range deletes on single-key KV writes.
