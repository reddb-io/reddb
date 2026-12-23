---
"@reddb-io/cli": patch
---

Conditions on dates, timestamps, decimals and money now compare the values, not their text. Before, `DELETE FROM t WHERE created < '2025-06-01'` deleted every row of a table with a `TIMESTAMP` column, and `amount < 50` was wrong for a `DECIMAL`. This covers `SELECT`, `UPDATE`, `DELETE` and `ON CONFLICT DO UPDATE`, with values in the text and with `$1`, and also `ORDER BY`, `MIN`, `MAX` and long `IN` lists. The built-in `created_at` and `updated_at` compare with dates too. Text without a time zone is UTC, and a date alone is its midnight. A condition with text that the column's type cannot hold, such as `created < 'yesterday'`, is now an error. Amounts in different currencies have no order in a condition.

`NOT IN` with parameters or a subquery and `LEFT JOIN ... WHERE b.id IS NULL` no longer select every row when the types differ, such as a `UUID` column with its text or a `DECIMAL` with an `INT`. `ENUM` columns compare with the names of their values: before, `DELETE FROM orders WHERE status <> 'paid'` deleted the paid orders too. An unknown name is an error, and so is such a condition on a subquery or in `HAVING`. `COLOR`, `BLOB`, `EMAIL`, country and currency columns read the text like an `INSERT` does. `CAST(name AS TEXT)` in a select list no longer adds quotes.
