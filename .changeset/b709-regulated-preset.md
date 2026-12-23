---
"@reddb-io/cli": patch
---

The preset `regulated` together with `--require-auth` creates the first administrator from `REDDB_USERNAME` and `REDDB_PASSWORD`, or from `--bootstrap-admin` and its password. Without them, the server waits for `POST /auth/bootstrap`, also after a restart. Before, it created nobody, and the next start failed.
