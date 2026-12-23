---
"@reddb-io/cli": patch
---

A checkpoint removes old row versions and deleted rows page by page instead of one by one. Each removal searched the table from its root and wrote the page again. Writers wait less for a checkpoint after many updates.
