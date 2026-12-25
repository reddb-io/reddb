---
"@reddb-io/cli": patch
---

A `SELECT` that finds its rows through a `BTREE` index reads each of them once. For `>= AND <`, `=` and `LIKE 'x%'` it read them twice.
