---
"@reddb-io/cli": patch
---

Apply the `SET CONFIG` permissions to every config write path: the HTTP config API (`PUT`/`DELETE /config/{key}`, `POST /config`) and keyed `PUT CONFIG red.config` now require an admin for `auth.`, `ai.`, `backup.`, `wal.`, `secret.`, `iam.`, `acl.` and `replication.` keys, check each key written, and audit HTTP writes with the actor. A login-protection environment variable with an invalid value now keeps its key locked at the default, logs an error and is reported as `env-invalid` instead of silently falling back to `red.config`.
