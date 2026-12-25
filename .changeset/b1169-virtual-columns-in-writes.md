---
"@reddb-io/cli": patch
---

`UPDATE` and `DELETE` read a `VIRTUAL` generated column as `SELECT` does. They read `NULL` instead: `WHERE` could change or delete rows that the same `SELECT` does not find, or find none, and `SET n = virtual_column` stored `NULL` (B-1169). `RETURNING` shows these columns now, also for `DELETE` and `ON CONFLICT` (B-1165).
