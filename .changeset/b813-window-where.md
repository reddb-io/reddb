---
"@reddb-io/cli": patch
---

A `SELECT` with a window function returns its rows again when `WHERE`, `PARTITION BY` or the window's `ORDER BY` uses a column that the statement does not select. It returned no rows or wrong numbers.
