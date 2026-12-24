---
"@reddb-io/cli": patch
---

A `JOIN` with `ORDER BY` and `LIMIT` is faster and needs far less memory (B-657). The server kept every row of the join and sorted all of them, also for `LIMIT 10`. It now keeps only the rows that can be in the answer, while the join runs. `ORDER BY` without `LIMIT` is faster in a join, too. The order of the rows is the same as before.
