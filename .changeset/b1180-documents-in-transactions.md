---
"@reddb-io/cli": patch
---

An `UPDATE`, `DELETE` or `SELECT` of a document inside a transaction uses the index also while other clients change the same collection. Before, it read the whole collection then, and the `UPDATE`s of the other clients waited for it. An `UPDATE` of a document no longer answers "0 rows" when another client takes back its change of the same document at that moment (B-1180).
