---
"@reddb-io/cli": patch
---

A save lets the writers go on earlier. It frees the rows in memory that it has written to the file only after that, and statements that waited for the save start as soon as its data is on the disk.
