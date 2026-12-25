---
"@reddb-io/cli": patch
---

An `INSERT` of one row no longer stores a second row with the same primary key when an `UPDATE` replaces the existing row at the same moment. It now waits for that `UPDATE` and is refused with the duplicate key error.
