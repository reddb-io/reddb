---
"@reddb-io/cli": patch
---

An `UPDATE` or `DELETE` of a range of an `INTEGER` primary key finds its rows through the index of the key when the range is short against the table: up to one key for every 32 rows. Before, an `UPDATE` did so for at most 128 keys and a `DELETE` never, and longer ranges read the whole table. (B-1016)
