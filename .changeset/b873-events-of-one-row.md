---
"@reddb-io/cli": patch
---

Changing or deleting one row by its ID, over HTTP, gRPC or a client, now sends its event to the queue of a table `WITH EVENTS`. Only the SQL statements did.
