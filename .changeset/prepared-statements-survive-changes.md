---
"@reddb-io/cli": patch
---

A prepared statement keeps working after `CREATE TABLE`, `CREATE INDEX` or another change of a definition. Before, the server refused it with `prepared_needs_replan` until the client prepared it again, so a connection pool could fail after every change. Now the server plans it again by itself. Over the PostgreSQL protocol it is still refused, before it runs, when the names or types of the columns that the client knows have changed: `cached plan must not change result type` (`0A000`), as in PostgreSQL.
