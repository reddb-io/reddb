---
"@reddb-io/cli": patch
---

On a store that keeps its tables on disk, UPDATE and DELETE find their target rows through BTREE indexes instead of walking the table, and `column IN (…)` is read through a BTREE index value by value (at most 64 values, no more rows than a range read admits).
