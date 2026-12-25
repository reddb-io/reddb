---
"@reddb-io/cli": patch
---

An index on a column or document field whose name is a SQL keyword, such as `level`, `key`, `path` or `data`, works without quotes: `CREATE UNIQUE INDEX i ON logs (level)`. Before, `UNIQUE` stored duplicates without an error, and no query used the index (B-500). If a table doesn't declare the column, `CREATE INDEX` now asks for the name in double quotes.

Such an index of an older version is built again when the database starts for the first time. If the table or collection has duplicates by now, the index stays as it was, `red.indices` shows it with `requires_rebuild`, and the log names two of the rows. Delete one of them and start the server again.

An old index on a name inside an object, such as `meta.level`, gave right answers, but queries did not use it. Create it again to make them faster.
