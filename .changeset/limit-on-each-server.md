---
"@reddb-io/cli": patch
---

In a cluster, `SELECT ... LIMIT n` without `ORDER BY` now takes at most `n` rows (and those that `OFFSET` skips) from each server. Until now every server sent all rows that matched, and the first one threw most of them away (B-1210).
