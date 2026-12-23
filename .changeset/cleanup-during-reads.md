---
"@reddb-io/cli": patch
---

Reads of a hypertable stay fast after a `DELETE` (B-728). When the clean-up of deleted rows met a running read, it left a deleted row in memory, and until a later pass every `GROUP BY` over a range of time read more blocks than it needs.
