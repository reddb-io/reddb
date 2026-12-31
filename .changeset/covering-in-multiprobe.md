---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Support bounded multi-probe `IN (...)` and same-column equality `OR` predicates (up to 64 probes) in `covering_btree_scan` (including K-way merge for trailing `ORDER BY`) and multi-prefix `OrderedEnd`.
