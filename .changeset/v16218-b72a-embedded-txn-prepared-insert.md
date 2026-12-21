---
"@reddb-io/cli": patch
---

Enable transaction-aware compiled typed parameterized INSERT execution inside explicit `BEGIN ... COMMIT` transactions and cache DDL-epoch-validated fast-insert plan tokens on prepared `ReddbStmt` handles without weakening WAL or MVCC durability barriers.
