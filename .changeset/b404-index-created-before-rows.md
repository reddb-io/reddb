---
"@reddb-io/cli": patch
---

Find every row through a `BTREE` or `UNIQUE` index on one column. From `CREATE INDEX` until the next restart, `IN`, `OR` and range conditions missed rows that were written after it and, in a table that didn't fit in memory, also rows that were there before, in `SELECT`, `UPDATE` and `DELETE`. A `SELECT` with a range could also return a row by its old value. Affects v1.60.6 to v1.62.23. The stored data and the index files are right, so nothing has to be rebuilt after the upgrade.
