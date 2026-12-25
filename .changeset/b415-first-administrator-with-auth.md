---
"@reddb-io/cli": patch
---

With `--auth` alone, the first start now creates the administrator from `REDDB_USERNAME` and `REDDB_PASSWORD`. Before, the server ignored both without a message. A database that was first started with `--auth` can later be started with `--require-auth` (B-415).
