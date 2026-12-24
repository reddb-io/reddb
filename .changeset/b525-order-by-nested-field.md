---
"@reddb-io/cli": patch
---

`ORDER BY deep.n` sorts by the field `n` in the object `deep`, also under an output name and with `LIMIT` (B-525). It used to sort by nothing or by another field `n`, so an `UPDATE` or a `DELETE` with such a subquery and a `LIMIT` could change the wrong rows.
