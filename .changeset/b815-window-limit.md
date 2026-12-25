---
"@reddb-io/cli": patch
---

`LIMIT` and `OFFSET` now come after a window function. `ROW_NUMBER()`, `RANK()` and the others see every row that `WHERE` keeps, not only the rows that are returned.
