---
"@reddb-io/cli": patch
---

`ALTER TABLE … ADD COLUMN … NOT NULL` without a `DEFAULT` is now an error when the table has rows, because they have no value for the new column. The error names the number of these rows. Before, the statement was accepted. Over the PostgreSQL protocol this error and the one of `SET NOT NULL` have the code `23502`. (B-1040)
