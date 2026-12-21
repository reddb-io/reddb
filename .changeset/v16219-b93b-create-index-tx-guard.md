---
"@reddb-io/cli": patch
---

Fail closed `CREATE INDEX` (including `UNIQUE`, `HASH`, `BTREE`, `BITMAP`, and `CONCURRENTLY`) inside explicit `BEGIN`/`SAVEPOINT` transactions (`B-93b`) before building/registering any index or advancing replication head LSN, matching `DROP INDEX` and leaving autocommit `CREATE INDEX` unchanged.
