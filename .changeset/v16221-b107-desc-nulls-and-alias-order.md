---
"@reddb-io/cli": patch
---

Fix `ORDER BY ... DESC NULLS FIRST/LAST` inverting `NULL` placement across runtime sorting, top-K, aggregate, window, join, DML update, and covering B-tree ordered aggregation paths, and resolve standalone `SELECT` output aliases in `ORDER BY`.
