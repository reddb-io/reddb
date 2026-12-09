---
"@reddb-io/cli": patch
---

Apply the `SET CONFIG` permissions to every way of reaching `red.config`: the HTTP config API (`PUT`/`DELETE /config/{key}`, `POST /config`), keyed `PUT CONFIG red.config`, `POST /ai/credentials` and the local AI model registry now require an admin for the `auth`, `ai`, `backup`, `wal`, `secret`, `iam`, `acl` and `replication` namespaces, check each key and audit HTTP writes with the actor; the generic KV surfaces (REST `kvs`, `/v1/kv`, `KV PUT/GET/DELETE`) refuse `red.config` under any spelling; and non-admins see `<redacted>` instead of the values in those namespaces. A login-protection environment variable with an invalid value now keeps its key locked at the default, logs an error and is reported as `env-invalid` instead of silently falling back to `red.config`.
