---
"@reddb-io/cli": patch
---

**Window functions now see every row of a table in a cluster.** Each server computed `ROW_NUMBER`, `RANK`, `LAG` and every other function with `OVER (...)` for its own rows only, and the answers were put together: with three servers a row number could appear three times, without an error. `SELECT DISTINCT` on columns without the key by which the table is distributed failed with "range ownership changed during distributed read", and `DISTINCT ON` could give a row for each server. Now the server that gets the statement answers from its own copy of the whole table. If the table has fewer copies than the cluster has servers, no server has all rows, and the statement is refused with a message that names the table.

Statements that compare only rows with the same key, such as `OVER (PARTITION BY id)` on a table distributed by `id`, still work with any number of copies.

A copy can be a moment behind: a row that was written on one server right before can still be missing in such an answer on another server. In 200 tries this happened once, and the row was there 21 ms later. A plain `SELECT` had none of these.
