---
"@reddb-io/cli": patch
---

An `INSERT` that leaves out a column, names the columns in another order or has `RETURNING` locks only its key and no longer the whole table. Many clients that insert into one table wait less for each other. The new counter `reddb_insert_table_locks_total` in `/metrics` says why an `INSERT` still locked its table.
