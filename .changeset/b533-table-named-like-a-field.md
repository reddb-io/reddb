---
"@reddb-io/cli": patch
---

`ABS(a.n)` and `a.n + 1` read the field `n` of the table or alias `a`, also in documents that have a field `a` of their own (B-533). They used to read inside that field, in the select list and in `ORDER BY`.
