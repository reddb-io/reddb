---
"@reddb-io/cli": patch
---

`DELETE` and `UPDATE` refuse a computed value next to text that its type cannot hold, such as `COALESCE(n, 0) <> 'abc'` or `ABS(n) NOT IN ('abc')` (B-958). Before, such a condition was true for every row. With a second table, as in `DELETE ... USING`, `UPDATE ... FROM` and `MERGE`, `NOT IN` with such text is refused too, also next to a plain column.
