---
"@reddb-io/cli": patch
---

An index on a field of documents no longer leaves out equal values of the other type. `n = 5` finds the number `5` and the text `"5"` with an index too, as it always did without one. This covers `=`, `IN`, `OR` and a subquery with `IN`, in `SELECT`, `COUNT`, `UPDATE` and `DELETE`, and a `TEXT` column that is asked for a number.
