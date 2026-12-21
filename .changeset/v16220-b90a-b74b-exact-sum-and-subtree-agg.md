---
"@reddb-io/cli": patch
---

Preserve exact 64-bit integer precision (`> 2^53`) and floating-point result types across standalone `DOCUMENT` and `TABLE` `SUM` / `AVG` aggregation paths (including borrowed document scans, parallel/radix numeric group-by, pushdown accumulators, covering BTREE ordered aggregation, and spill codec round-trips), and wire opt-in default-OFF (`REDDB_BTREE_SUBTREE_SUMMARY=1`) covering BTREE subtree range aggregation into SQL query execution with strict fail-closed safety gates.
