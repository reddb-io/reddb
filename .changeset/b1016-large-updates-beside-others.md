---
"@reddb-io/cli": patch
---

An `UPDATE` of many rows no longer stops one-row `UPDATE`s and `INSERT`s of the same table, as long as it changes no column of a primary key, a `UNIQUE` rule or a foreign key. Before, they waited until it had found and written all of its rows. An `INSERT` still waits if the table has another `UNIQUE` rule beside its key. The large `UPDATE` itself finds its rows through an index only for a range of the key or of an indexed column; other conditions still read the whole table while others change rows. (B-1016)
