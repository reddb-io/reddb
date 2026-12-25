---
"@reddb-io/cli": patch
---

An `UPDATE` in a transaction that computes its values (`SET n = n + 1`) no longer changes rows that somebody else has inserted after the transaction began. A `SELECT` of the same transaction does not see them either. (B-1043)
