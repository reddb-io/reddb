---
"@reddb-io/cli": patch
---

Preserve signed numeric literals across repeated queries on the same connection. Filtered aggregates on declared tables resolve column positions once per statement and create a temporary directory only when a batch spills to disk.

During an unindexed aggregate scan, discard definite integer equality mismatches before checking row visibility. Matching rows retain the usual visibility checks, and serializable reads and budgeted scans retain their existing visitation order.

Accumulate ungrouped COUNT(*) queries in one counter after each row passes its visibility checks and WHERE clause.

Reuse the physical column positions and proven integer equality result during aggregate scans over rows with the same layout.
