---
"@reddb-io/cli": patch
---

The column list after a `WITH` name now names the columns: `WITH q (x) AS (SELECT id FROM a) SELECT x FROM q` returned `NULL` in every row, and an `INSERT` stored those `NULL`s. A list with more names than the `SELECT` has columns is an error, and so is a list for `SELECT *`.
