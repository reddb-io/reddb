---
"@reddb-io/cli": patch
---

`TRUNCATE`, `DROP TABLE` and `ALTER TABLE` wait for an `EXPLAIN ANALYZE SELECT` that runs, as they do for the `SELECT` itself (B-1130).
