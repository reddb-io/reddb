---
"@reddb-io/cli": patch
---

In a `JOIN`, `o.email` no longer shows the `email` of another table if the row of `o` has none (B-531). This also held for `WHERE`, so an `UPDATE`, a `DELETE` or an `ON CONFLICT DO UPDATE` with such a join in a subquery could change the wrong rows.
