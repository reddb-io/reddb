---
"@reddb-io/cli": patch
---

Never give a wrong answer for a SELECT over a view. RedDB ran the view and ignored most of the outer statement without an error: `SELECT COUNT(*) FROM v`, `GROUP BY`, `ORDER BY`, `DISTINCT` and a shorter column list returned the rows of the view instead, and `INSERT ... SELECT` stored them. A view that only filters and picks columns now works like a table, also in a join. For a view that groups, joins or limits rows, the outer statement can pick columns and use `LIMIT`; what would be wrong now gives an error, and so does a column that the view does not have. `EXISTS` in the `WHERE` of a nested `SELECT` (in `IN (...)`, `FROM (...)` or `WITH`) also gives an error now; it found no rows before.
