---
"@reddb-io/cli": patch
---

Joins, vector searches and `EXPLAIN` no longer slow down with the number of rows in other tables. To plan such a statement, the server walked all rows in memory, of every table, up to three times, and read the stored description of the whole database. Now it reads the row counters and keeps the list of indexes until it changes. `CONFIG` commands, `DROP` and `TRUNCATE` did the same to learn the kind of one collection (B-1094).
