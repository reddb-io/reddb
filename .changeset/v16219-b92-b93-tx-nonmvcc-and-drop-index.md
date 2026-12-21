---
"@reddb-io/cli": patch
---

Replicate `DROP INDEX` through the primary logical replication outbox and compare full index definitions on replicated `CREATE INDEX` so followers drop and recreate same-name indexes accurately live and across reopen (`B-93`), and fail closed non-MVCC specialized mutators (`HLL`/`SKETCH`/`FILTER`, `CONFIG`, `GRAPH` node/edge `UPDATE`, non-versioned `VECTOR` `DELETE`, and `DROP INDEX`) inside explicit `BEGIN ... ROLLBACK` transactions (`B-92`).
