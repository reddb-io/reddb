---
"@reddb-io/cli": patch
---

Refuse a view that reads itself with a clear error. A query can have at most 256 joins, 128 `UNION`s, 32 nested levels and 4,096 tables. A view and a collection can no longer share a name.
