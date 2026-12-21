---
"@reddb-io/cli": patch
---

fix(cluster): route secondary-key `UPDATE`/`DELETE` through owner-range-scoped replicated scatter-writes (`B-82`), enforce error-checked `CREATE INDEX`/`DROP INDEX` cluster DDL propagation (`B-81a`), and make cluster statement classification exhaustive so mutating DML/DDL never silently falls back to `LocalOnly`.
