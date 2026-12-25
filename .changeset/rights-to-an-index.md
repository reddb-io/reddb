---
"@reddb-io/cli": patch
---

`CREATE INDEX` needs the right to read the column, and `CREATE UNIQUE INDEX` is refused on a column that is masked for the user. Only `CREATE SCHEMA` and `DROP SCHEMA` change the names of schemas; `SET CONFIG schema.<name>` is refused.
