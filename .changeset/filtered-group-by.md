---
"@reddb-io/cli": patch
---

`GROUP BY` on one column with integer conditions in `WHERE`, such as `amount >= 100`, now reads only the columns it needs. A repeated query uses the same column cache as the query without `WHERE`. When several connections ask at once, only one of them builds that cache, and it reads only the columns that the cache keeps.
