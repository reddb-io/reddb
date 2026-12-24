---
"@reddb-io/cli": patch
---

Binary answers over RedWire (`QueryBinary`) contain every row and column again. Before, `WHERE id = 2` could miss a row whose `INSERT` left a column out, after a restart, and rows inserted after `DROP COLUMN` and `ADD COLUMN`. `SELECT *` could leave out a column that was added after the server started.
