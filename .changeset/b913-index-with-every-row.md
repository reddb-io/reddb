---
"@reddb-io/cli": patch
---

A `BTREE` index now has an entry for every row, also for rows without a value in the indexed column. Until now such rows were left out. A query could then miss them, for example with `WHERE n IS NULL`, `ORDER BY n`, or with an index on several columns of which one has no value. An `UPDATE` or `DELETE` with such a condition missed them too.

Queries for rows without a value now use the index, which makes them much faster in large tables. A checkpoint takes a little longer if many rows have no value in the column.

Existing indexes are not rebuilt. The server uses them where they are complete and reads the table where they are not. To get the full speed for an old index with missing rows, drop it and create it again. (B-913)
