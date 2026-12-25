---
"@reddb-io/cli": patch
---

`SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` now makes a PostgreSQL connection read-only. Before, the answer was OK and the client could still write (B-1069). `SET TRANSACTION` now changes the open transaction: `READ ONLY` at any time, the isolation level and `READ WRITE` before its first statement (B-1070). Later, without a transaction or after a `SAVEPOINT` it is an error, as is every mode that RedDB doesn't know. `ROLLBACK TO SAVEPOINT` also takes back a change of `default_transaction_isolation`.
