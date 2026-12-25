---
"@reddb-io/cli": patch
---

After the first save of a table, reading a row by its key no longer reads the whole table while an `UPDATE` of this row waits for the disk.
