---
"@reddb-io/cli": patch
---

`LIKE` gives the same answer everywhere (B-418). Inside `EXISTS` and `NOT EXISTS`, in a `CASE` of an `UPDATE`, and in parentheses with an expression, as in `NOT (LOWER(email) LIKE '%@example.com')`, it was false for every row without an error, so a `DELETE` could remove every row. `ENDS WITH` had the same problem in `EXISTS`, and `~` in a `JOIN` and in a `CASE` of an `UPDATE`. `LIKE` now also works in a `CASE` of a `SELECT`, accepts another column, an expression or `$1` as pattern, also with `NOT LIKE`, matches a value that contains `%`, and `_` matches one character with an accent. `ILIKE` now works on numbers, as `LIKE` does. A `DELETE` or `UPDATE` with `NOT ILIKE` or `NOT` before a boolean column no longer changes the rows where the column is empty, which a `SELECT` with the same condition doesn't list.
