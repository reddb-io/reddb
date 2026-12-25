---
"@reddb-io/cli": patch
---

`SELECT … FROM QUEUE`, `QUEUE LEN` and `QUEUE MOVE` could wait forever for a write at the same moment, for example a `QUEUE PUSH` on a primary or a change from the primary on a replica. The write waited for the reader too, so the server accepted no other write until its restart. Such a reader no longer keeps the messages locked while it reads their attempts.
