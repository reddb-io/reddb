---
"@reddb-io/cli": patch
---

Fail closed before the first write when `INSERT INTO <vector> VECTOR (...)` supplies unpersisted column names so `RETURNING *` never fabricates dropped columns, and restore logical-ID fallback for `WHERE id = ...` on borrowed document scans strictly when the document JSON body does not define an explicit `id` field.
