---
"@reddb-io/cli": patch
---

An `UPDATE` of one row that could not be written to the disk no longer keeps queries from the indexes of its table until the next restart, and old row versions are removed again.
