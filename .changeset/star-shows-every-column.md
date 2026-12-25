---
"@reddb-io/cli": patch
---

`SELECT *` lists every column that some row of the answer has. Before, a column that only a few rows have could be missing in the whole answer, without an error: with documents that have different fields, and with tables after `ADD COLUMN`. The same is true for the rows of the other servers of a cluster. `SELECT *` is also faster and needs less memory: rows with the same columns share the names. A `UNION` of two `SELECT *` still needs the same number of columns on both sides, as in PostgreSQL: if one side has a column more that was left out before, the statement is refused now. (B-475)
