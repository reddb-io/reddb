---
"@reddb-io/cli": patch
---

A `CREATE UNIQUE INDEX` that ends while an `UPDATE` or `INSERT` of the same table is under way no longer leaves two rows with one value under the new rule: the statement looks at the rules again before it stores its rows. (B-1042)
