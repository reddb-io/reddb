---
"@reddb-io/cli": patch
---

`ALTER TABLE ... DROP COLUMN` now removes the values from the rows, and the indexes on the column. Before, `SELECT *` still showed the values, and a new column with the same name brought them back. If you dropped a column with an earlier version, run the statement again to remove its values.
