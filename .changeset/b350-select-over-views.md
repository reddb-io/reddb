---
"@reddb-io/cli": patch
---

Fix SELECT over a view. RedDB ran the view and ignored most of the outer statement without an error: `SELECT COUNT(*) FROM v`, `GROUP BY`, `ORDER BY`, `DISTINCT` and a shorter column list returned the rows of the view instead, and `INSERT ... SELECT` stored them. A view now works like a table with the same rows, also when it groups, joins or reads another view. A `WHERE` on a column that the view renames or computes uses that column.

In `FROM (SELECT ...)`, `ORDER BY` can now use a name from the outer select list, and window functions see all rows before `LIMIT`.
