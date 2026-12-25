---
"@reddb-io/cli": patch
---

`ALTER TABLE … ALTER COLUMN … SET NOT NULL` is now an error when rows have no value in the column. The error names the number of these rows. Before, the statement was accepted and the rows stayed without a value. A column that already is `NOT NULL` stays as it is. (B-999)
