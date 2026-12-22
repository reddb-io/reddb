---
"@reddb-io/cli": patch
---

Reuse validated document rows in selective BTREE range queries to avoid a second disk read when the query memory budget permits.
