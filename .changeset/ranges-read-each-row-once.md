---
"@reddb-io/cli": patch
---

A condition on a range, and an `IN` list, that use the index of a column now read each matching row once instead of twice, in the order in which the rows are stored. A range with a `LIMIT` stops after the rows that the answer needs. (B-610)
