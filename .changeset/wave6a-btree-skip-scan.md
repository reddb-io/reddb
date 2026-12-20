---
"@reddb-io/cli": patch
---

Implement PG 18/19-style B-Tree Skip Scan across both resident (`SortedCompositeIndex`) and durable disk-paged (`RuntimeBtreeIndex`) composite B-tree indexes. Queries omitting leading or intermediate composite index columns (such as `WHERE b = ?`, `WHERE b BETWEEN ? AND ?`, `WHERE a BETWEEN ? AND ? AND b = ?`, `WHERE a IN (...) AND b = ?`, or 3-column `WHERE a = ? AND c = ?` including nullable leading columns) now hop over distinct prefixes in `O(D * log N)` instead of scanning `O(N)` rows, with a stress-first prefix-cardinality cost guardrail and `index_skip_scan` visibility in `EXPLAIN`.
