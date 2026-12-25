---
"@reddb-io/cli": patch
---

`AS OF` in a subquery, a `WITH` query or a view is an error now (B-478). Before, it was ignored there without an error, so `DELETE FROM users WHERE id IN (SELECT id FROM users AS OF TAG 'v1')` also deleted rows that were added after `v1`.

`SELECT * FROM users AS  OF TAG 'v1'` returns the rows of `v1`, also with more than one space, a line break or a comment between `AS` and `OF` (B-1047). Before, such a statement returned the current rows without an error.
