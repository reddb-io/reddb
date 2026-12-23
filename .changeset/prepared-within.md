---
"@reddb-io/cli": patch
---

**Prepared statements with `WITHIN TENANT` work.** Before, such a statement with `IN (…)` returned no rows and no error when it was prepared, and every other one was refused with `Unknown query mode`. The same happened over HTTP and in the Rust API when values were sent for `$1`. The tenant, user and role of `WITHIN` count for one run of the statement only, never for the next statement of the connection, and each run checks again whether the user may name them.
