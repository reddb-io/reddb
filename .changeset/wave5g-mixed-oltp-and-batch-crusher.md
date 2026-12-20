---
"@reddb-io/cli": patch
---

Fix P0 `B-34` checkpoint visibility race & ship Wave 5G Mixed OLTP / Batch throughput fixes: eliminate the stale `has_backing` TOCTOU race in fast point/IN/range lookups across concurrent resident-to-backed checkpoints (plus `Acquire` idle-state hardening on `fresh_read_snapshot_arc`), replace `block_in_place` in RedWire's direct loop with non-blocking inline point-select + `spawn_blocking` offload, replace the table-wide `__table_rmw_update__` mutex with a shared/exclusive update-table gate enabling parallel distinct-PK `UPDATE` `fdatasync` coalescing, defer multi-row batch `fdatasync` outside `row_constraint_lock`, support multi-row parameterized `INSERT` on `FastParamInsertPlan`, and reuse a single `StorageValueWriter` across bulk-insert entity serialization.
