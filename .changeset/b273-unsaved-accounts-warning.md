---
"@reddb-io/cli": patch
---

Warn whenever a user, password, role, API key or access right changes while the vault is off, because those changes are lost when the server stops. With login on, the server also warns at startup.
