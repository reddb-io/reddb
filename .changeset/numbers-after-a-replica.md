---
"@reddb-io/cli": patch
---

`SERIAL` and identity columns go on with the right number on a server that was a replica, and after a restore to a point in time. Before, they started again at a number that was already in use: an `INSERT` was refused as a duplicate, or without a primary key the same number was stored twice. The first `INSERT` into such a table compares the counter with the stored rows once. That also repairs databases that already have the fault.
