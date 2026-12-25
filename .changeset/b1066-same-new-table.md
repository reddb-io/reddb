---
"@reddb-io/cli": patch
---

On a primary, `CREATE TABLE` with a `PRIMARY KEY` and an `INSERT` beside it no longer answer `commit_uncertain` with "replicated collection creation conflicts with …". Two copies of the same definition could look different.
