---
"@reddb-io/cli": patch
---

`SELECT` on a stream with `SET RETENTION` returns the rows that were inserted without a `created_at`. Before, it left them out as soon as the retention was set, while `COUNT(*)` counted them. The rows were never deleted.
