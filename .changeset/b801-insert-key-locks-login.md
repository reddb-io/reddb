---
"@reddb-io/cli": patch
---

An `INSERT` of one row by a user who is logged in locks only its own primary key, as it already did without a login. It no longer waits until running `UPDATE`s of other rows are on disk.
