---
"@reddb-io/cli": patch
---

Reduce grouped SQL COUNT(*) scan overhead by preparing per-row arguments only for aggregates that read a column.
