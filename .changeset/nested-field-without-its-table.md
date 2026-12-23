---
"@reddb-io/cli": patch
---

An `UPDATE` or upsert is now refused if its subquery uses a field inside an object without the name of its table, in a `JOIN` or in an `ORDER BY` with `LIMIT` or `OFFSET`. Write `docs.body.deep.n` instead of `deep.n` or `body.deep.n`. In such a `JOIN`, also write table names and aliases in the same upper and lower case as in `FROM`.
