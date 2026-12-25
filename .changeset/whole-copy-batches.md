---
"@reddb-io/cli": patch
---

The first save after a large load is faster. A save that copies a whole table wrote its index entries in hundreds of small steps, each with its own waits for the disk.
