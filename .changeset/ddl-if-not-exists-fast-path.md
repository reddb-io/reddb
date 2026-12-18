---
"@reddb-io/cli": patch
---

Short-circuit idempotent `CREATE TABLE IF NOT EXISTS` and `CREATE [UNIQUE] INDEX [CONCURRENTLY] IF NOT EXISTS` statements when the target table or index already exists, probing under `Catalog(IS)` instead of acquiring exclusive DDL, publication, or topology locks.
