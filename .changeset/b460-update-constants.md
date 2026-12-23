---
"@reddb-io/cli": patch
---

An `UPDATE` or `ON CONFLICT DO UPDATE` whose `WHERE` has a subquery now returns an error when that subquery could choose the wrong rows. Before, such a statement changed the wrong rows or none. It is refused when the subquery has:

- a value in its select list that could change: text that looks like a number, such as `'007'`, empty text, a number like `2.0`, or another subquery. Write `TRIM('007 ')` and `CAST(2 AS FLOAT)`.
- a window function in `ORDER BY`. Give it a name in `FROM (SELECT ...)` and sort by that name.
- a view that isn't materialized. Read its tables directly.
