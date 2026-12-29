---
"@reddb-io/cli": patch
---

A primary that became a replica while a client had an open transaction could miss rows or show wrong ones. Such a transaction is now rolled back at the change of role, and its client gets an error that says so (B-1175).
