---
"@reddb-io/cli": patch
---

`INSERT … ON CONFLICT DO UPDATE … RETURNING *` returns all columns when the row was already there. It returned only `rid` (B-1163).
