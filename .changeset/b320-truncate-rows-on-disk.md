---
"@reddb-io/cli": patch
---

`TRUNCATE` now removes every row again. From v1.61.0 to v1.62.23 it kept the rows that a checkpoint had already moved to disk, and still reported success. `DELETE FROM <name>` was not affected.
