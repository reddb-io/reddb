---
"@reddb-io/cli": patch
---

`UPDATE` and `DELETE` with `column IN (...)` find their rows through the primary key or a `HASH` index also when the table is on disk. Before, each statement read the whole table once it had about 32,000 rows; `SELECT` was not affected.
