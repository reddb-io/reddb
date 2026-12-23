---
"@reddb-io/cli": patch
---

Find every row through a `BTREE` or `UNIQUE` index on one column. Rows written after `CREATE INDEX` were missing from `IN`, `OR` and range conditions until the next restart, also in `UPDATE` and `DELETE`, and a `SELECT` with a range could return a row by its old value. Affects v1.27.10 to v1.62.23. The stored data and the index files are right, so nothing has to be rebuilt after the upgrade.
