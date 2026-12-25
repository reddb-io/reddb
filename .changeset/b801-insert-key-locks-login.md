---
"@reddb-io/cli": patch
---

An `INSERT` by a user who is logged in locks only its own primary keys, also with several rows. It no longer waits until running `UPDATE`s of other rows are on disk.
