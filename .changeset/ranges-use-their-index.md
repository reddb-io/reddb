---
"@reddb-io/cli": patch
---

Conditions on a range, and long `IN` lists, now use the index of the column before the first checkpoint too, and for up to a fifth of the rows, at most 200,000. v1.62.24 read the whole table in these cases. A query with `LIMIT` and without `ORDER BY` keeps the old limit, 1/32 of the rows.
