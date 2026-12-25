---
"@reddb-io/cli": patch
---

Fix SELECT over a view. RedDB ran the view and ignored most of the outer statement without an error: `SELECT COUNT(*) FROM v`, `GROUP BY`, `ORDER BY`, `DISTINCT` and a shorter column list returned the rows of the view instead, and `INSERT ... SELECT` stored them. Most joins with a view gave wrong rows, and a `DELETE` with such a join could remove every row. A view now works like a table with the same rows, also when it groups, joins or reads another view. A `WHERE` on a column that the view renames or computes uses that column. `UPDATE` and `ON CONFLICT` accept a view in a subquery again.

In `FROM (SELECT ...)`, `ORDER BY` can now use a name from the outer select list, window functions see all rows before `LIMIT`, and the nested `SELECT` can use `EXISTS`.

Fix `WHERE rid = n` on a subquery or a `WITH`: `SELECT ... FROM (SELECT ...) AS t WHERE rid = n` gave no row.
