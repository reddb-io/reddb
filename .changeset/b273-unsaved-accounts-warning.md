---
"@reddb-io/cli": patch
---

Warn when a user, password, role, API key or access right is changed over HTTP, gRPC or SQL while the vault is off, because those changes are lost when the server stops. With login on, the server also warns at startup.
