---
"@reddb-io/cli": patch
---

After a rolled back `INSERT`, a range on a `BTREE` index could read the whole table until the next checkpoint: the cleanup removed the row and left its index entry (B-850). The entry now goes with the row, and the range keeps using the index.
