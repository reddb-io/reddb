---
"@reddb-io/cli": patch
---

Route single-segment resident SQL `GROUP BY` queries directly to the single-pass `FastSingleGroupTable` path instead of 2-stage radix scatter/gather, while preserving parallel radix execution for multi-segment resident tables and paged/backed execution paths, gated by the `REDDB_DISABLE_SINGLE_SEG_DIRECT_GROUP_BY` kill switch.
