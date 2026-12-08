---
"@reddb-io/cli": patch
---

Throttle password logins with per-principal and per-source token buckets that answer `429` with `Retry-After` before hashing, and cut the per-login cost of persistent session issuance by writing the credential record in one buffered write.
