---
"@reddb-io/cli": patch
---

Close every way around the `red.config` permissions. The HTTP config API (`PUT`/`DELETE /config/{key}`, `POST /config`), keyed `PUT CONFIG red.config`, `POST /ai/credentials` and the local AI model registry now require an admin for the `auth`, `ai`, `backup`, `wal`, `secret`, `iam`, `acl` and `replication` namespaces, check each key and audit HTTP writes with the actor. `red.config` is now a system collection: the generic collection APIs (rows, entities, scan, KV, bulk, watch) and SQL never write it and serve it only to admins, and non-admins see `<redacted>` instead of sensitive values in `SHOW CONFIG` and `GET /config`. The retired `red_config` name is refused as reserved on every API. A login-protection environment variable with an invalid value now keeps its key locked at the default, logs an error and is reported as `env-invalid` instead of silently falling back to `red.config`.
