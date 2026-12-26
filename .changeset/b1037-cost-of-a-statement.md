---
"@reddb-io/cli": patch
---

Statements in a transaction cost less CPU time, above all `BEGIN`, `COMMIT` and `ROLLBACK` (B-1037). Log lines of a statement no longer have the field `query_len`; `conn_id` and `tenant` stay.
