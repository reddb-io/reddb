---
"@reddb-io/cli": minor
---

A `STRICT` table refuses events whose condition names a column that it doesn't have. Until now every row read such a name as `NULL`, so `WITH EVENTS TO q WHERE NOT (typo = 1)` sent an event for all of them. In other tables a later row can have the field, so the statement is accepted and its message says which names the table doesn't declare. `EVENTS BACKFILL … WHERE` refuses such a name as `DELETE` does.
