---
"@reddb-io/cli": patch
---

A subquery in a `JOIN` now runs. Before, `WHERE e.id NOT IN (SELECT ...)` accepted every joined row and `IN`, `=` and `<>` accepted none, without an error, so a `DELETE` or `INSERT ... SELECT` that chose its rows with such a `JOIN` could delete or write too many. Subqueries in the select list and in `ORDER BY` of a `JOIN` gave `FALSE` or `NULL`. The subqueries of a view or `WITH` query that is joined run too; before, its `WHERE ... IN (SELECT ...)` accepted no row. A subquery that reads a column of the outer row is now refused at every depth, also in a statement without a `JOIN`; before, it could find nothing, without an error. `UPDATE ... SET` with a subquery inside a `CASE` stored the value for "no match" in every row; `SET` now refuses a subquery. A nested `SELECT` that uses `EXISTS` or `NOT EXISTS` is an error, also in a `JOIN`.
