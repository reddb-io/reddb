---
"@reddb-io/cli": patch
---

An `UPDATE` of many rows no longer stops one-row `UPDATE`s and `INSERT`s of the same table, as long as it changes no column of a primary key, a `UNIQUE` rule or a foreign key. Before, they waited until it had found and written all of its rows. The large `UPDATE` itself still reads the whole table while others change rows. (B-1016)
