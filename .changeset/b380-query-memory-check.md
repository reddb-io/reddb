---
"@reddb-io/cli": patch
---

Fix a server that could stop while several connections read at the same time. The memory accounting reported a buffer as released twice when another thread had released it. A real double release is now logged and no longer stops the server.
