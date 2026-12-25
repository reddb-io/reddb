---
"@reddb-io/cli": patch
---

`TRUNCATE`, `DROP TABLE` and `ALTER TABLE` wait for an `EXPLAIN ANALYZE SELECT` and an `EXPLAIN ANALYZE VECTOR SEARCH` that runs, like for every other read (B-1130).
