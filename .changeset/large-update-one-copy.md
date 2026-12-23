---
"@reddb-io/cli": patch
---

perf: an `UPDATE` of most rows of a table with more than 65,536 rows no longer stops for checkpoints between its parts. It could reach the statement deadline, and writers of other tables waited for all of it.
