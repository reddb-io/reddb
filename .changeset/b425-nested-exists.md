---
"@reddb-io/cli": patch
---

`EXISTS` and `NOT EXISTS` in the `WHERE` of a nested `SELECT` now return an error. This also applies to a view with `EXISTS` that is used in a nested `SELECT` or a `JOIN`. Before, such a `SELECT` found no rows, without an error, and in a `JOIN` a `NOT IN (SELECT ...)` with it accepted every row, so a `DELETE` could remove all of them. Use `IN (SELECT ...)` there.
