---
"@reddb-io/cli": patch
---

`ALTER TABLE ... DROP COLUMN` is refused while a view names the column, and the error says which view, if you may see it. A view with only `SELECT *` doesn't stop the statement.
