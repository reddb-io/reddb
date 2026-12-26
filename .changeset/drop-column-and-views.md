---
"@reddb-io/cli": patch
---

`ALTER TABLE ... DROP COLUMN` is refused while a view, or the condition of the table's events (`WITH EVENTS ... WHERE`), names the column. The error says which one, if you may see it. A view with only `SELECT *` doesn't stop the statement.
