---
"@reddb-io/cli": patch
---

A sort key that the server can't compute is now an error instead of being ignored: a window function or `EXISTS` in `ORDER BY`, and a name from the select list inside an expression, such as `ORDER BY ABS(diff)`. Before, the rows kept their stored order, so a `LIMIT` returned the wrong rows and a `DELETE` with such a subquery removed them.
