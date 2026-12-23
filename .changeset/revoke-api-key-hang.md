---
"@reddb-io/cli": patch
---

Revoking an API key on a server with an encrypted vault no longer makes the whole server stop answering, and the key no longer appears in the log of slow requests.
