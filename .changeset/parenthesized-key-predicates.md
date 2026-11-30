---
"@reddb-io/cli": patch
---

A parenthesised predicate is the same predicate: `WHERE completed_at IS NULL AND (id = $1)` and `... AND (id = $1 OR id = $2)` lower to the typed filter they have without parentheses, so SELECT, UPDATE and DELETE find their rows through the key and BTREE indexes instead of walking the table. UPDATE and DELETE also read a disjunction of equalities on one column through a BTREE index, as they read `IN (...)`. On STG these statements took about 1 s each on `park_usage_allocations`.
