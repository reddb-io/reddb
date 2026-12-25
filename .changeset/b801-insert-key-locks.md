---
"@reddb-io/cli": patch
---

After the first save of a table, an `INSERT` of one row with a new primary key no longer waits until running `UPDATE`s of other rows are on disk.
