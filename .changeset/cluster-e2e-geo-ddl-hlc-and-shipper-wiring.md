---
"@reddb-io/cli": minor
---

Wire declarative geo-partitioning SQL DDL (`CREATE TABLE ... PARTITION BY LIST/HASH (...) WITH (...)` and `ALTER TABLE ... SET PLACEMENT (...)`) into the live cluster catalog and `PlacementPolicyStore`, advance per-range HLC safe time and attach `min_hlc_ts` to `rbm2.` causal bookmarks on 2PC commits (with multi-range `REPEATABLE READ`/`SERIALIZABLE` reads enabled under `enable_distributed_txn`), and upgrade the mirror shipper `drain_and_merge` path to coalesce non-adjacent multi-range batches in strict per-range FIFO order.
