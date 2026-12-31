---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Route native Node `runManySync` prepared inserts directly through the columnar batch path with rollback on secondary-index errors, and reduce per-row allocations on prepared point lookups and short ordered pages while preserving MVCC, durability, and policy guards.
