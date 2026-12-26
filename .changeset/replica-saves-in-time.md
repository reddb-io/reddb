---
"@reddb-io/cli": patch
---

A replica saves before so many rows of a table have changed that the save writes the whole table again. A primary did so already. The saves of a replica are therefore shorter, and need less room on the disk.
