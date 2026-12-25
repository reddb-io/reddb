---
"@reddb-io/cli": patch
---

A commit with more than 16,384 rows no longer makes the next checkpoint copy every other changed table. Only the table of that commit is copied. The others are saved row by row, as after small commits.
