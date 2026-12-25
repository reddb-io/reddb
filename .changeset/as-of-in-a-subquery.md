---
"@reddb-io/cli": patch
---

`AS OF` in a subquery, a `WITH` query or a view is an error now. Before, it was ignored there without an error, so `DELETE FROM users WHERE id IN (SELECT id FROM users AS OF TAG 'v1')` also deleted rows that were added after `v1`. `AS OF` of the statement itself now also works with more than one space, a line break or a comment between the two words. Before, such a statement returned the current rows. (B-478)
