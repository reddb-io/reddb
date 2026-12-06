---
"@reddb-io/cli": patch
---

Speed up SQL `GROUP BY` with a single `COUNT(*)` on integer keys by keeping counts inline and partitioning larger group tables.
