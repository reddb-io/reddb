---
"@reddb-io/cli": patch
---

Statements in a transaction cost less CPU time, and a `COMMIT` no longer gets slower with every table in the database (B-1037). It copied the definitions of all of them. Log lines of a statement no longer have the field `query_len`; `conn_id` and `tenant` stay.
