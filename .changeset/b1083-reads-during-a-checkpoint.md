---
"@reddb-io/cli": patch
---

Reads by primary key or by an index no longer wait while a checkpoint writes the catalog, and one waiting read no longer stops the other connections.
