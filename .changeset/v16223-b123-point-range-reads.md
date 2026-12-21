---
"@reddb-io/cli": patch
---

Reduce parsing for point reads with a single `?` parameter. Small paged BTREE `BETWEEN` queries can reuse rows already decoded for index validation, while larger ranges keep the existing ID lookup.
