---
"@reddb-io/cli": minor
"@reddb-io/sdk": minor
---

Add support for partial indexes (`CREATE [UNIQUE] INDEX ... WHERE <predicate>`), including `ON CONFLICT (...) WHERE` inference, deterministic predicate validation, RBAC/masking enforcement on predicate columns, zero-heap-fetch partial covering B-tree scans, and full MVCC/checkpoint/reopen maintenance with zero `.rdb` format changes.
