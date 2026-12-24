---
"@reddb-io/cli": patch
---

`INSERT INTO … KV` keeps one value for each key when several connections write the same new key at the same moment. Before, the key could be stored twice, and an older value could come back after `KV DELETE`. An `INSERT` of one pair now replaces the value of a key that exists, as `KV PUT` and an `INSERT` of several pairs do. `KV PUT`, `INSERT` and `KV DELETE` also remove the extra values of keys that were stored twice before the update. `COMMIT` now reports a serialization conflict when another connection wrote the same new key since `BEGIN`; before, both values were stored.
