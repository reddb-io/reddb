---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Eliminate redundant boot superblock reads, file format probes, hardware envelope detections, `red.config` full scans, and eager B-tree proof-state allocations on cold `open()`, and defer background index/count worker wakeup past initial startup.
