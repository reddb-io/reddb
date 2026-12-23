---
"@reddb-io/cli": patch
---

`UPDATE` of graph nodes and edges, and `PUT`, `ROTATE` and `DELETE CONFIG`, work again inside `BEGIN … COMMIT` when the graph or the `CONFIG` collection is `VERSIONED`. Since v1.62.19 they were refused in every transaction. Without `VERSIONED` they stay refused, because a `ROLLBACK` could not bring the old values back.
