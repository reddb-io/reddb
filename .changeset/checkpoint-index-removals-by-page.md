---
"@reddb-io/cli": patch
---

A checkpoint removes the index entries of changed and deleted rows page by page instead of one by one. Each removal searched the index from its root and wrote the page again. Writers wait less for a checkpoint of a table with indexes.
