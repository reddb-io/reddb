---
"@reddb-io/cli": patch
---

Warn at startup, and whenever a user, password, role, API key or access right changes, if login is on without the vault, because those changes are lost when the server stops.
