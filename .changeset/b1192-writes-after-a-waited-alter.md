---
"@reddb-io/cli": patch
---

A `DELETE` or `UPDATE` that waited for an `ALTER TABLE` is refused with `unknown column` if it names a column that was dropped or renamed meanwhile.
