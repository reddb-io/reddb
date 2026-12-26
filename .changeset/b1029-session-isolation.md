---
"@reddb-io/cli": patch
---

`SET default_transaction_isolation` now has an effect: every later `BEGIN` of the session without a level uses it. `SHOW default_transaction_isolation` and `SHOW transaction_isolation` say what is true, `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL`, `SET LOCAL` and `RESET` work, and a wrong level is an error. `RESET ALL` and `DISCARD ALL` work on the PostgreSQL port, so a connection pool can hand a clean connection to its next client. HTTP and gRPC requests have no session and refuse the setting. A plain `BEGIN` without the setting is still snapshot isolation.
