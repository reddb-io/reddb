---
"@reddb-io/cli": patch
---

Unify the `reddb-ffi` SQL transaction connection ID and lock with `primary_session` so `BEGIN` / `ROLLBACK` / `COMMIT` transactions interoperate consistently with `sync.row.v1`, `query.open`, `tx.*`, `get`, `insert`, `reddb_exec`, and prepared statements while preserving concurrent lock-free autocommit execution.
