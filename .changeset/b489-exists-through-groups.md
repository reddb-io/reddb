---
"@reddb-io/cli": patch
---

`EXISTS (SELECT … FROM other WHERE other.a = this.b)` no longer walks over all rows of the inner table for each outer row. With 10,000 outer and 100,000 inner rows that was up to a billion rows. Now each outer row looks only at the inner rows with its value. It works for whole numbers, text and UUIDs of the same kind on both sides, in `SELECT` and `DELETE`, with and without `NOT`.
