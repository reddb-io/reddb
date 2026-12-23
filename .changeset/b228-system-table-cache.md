---
"@reddb-io/cli": patch
---

A query that names a system table by its old name, such as `red_queue_meta`, no longer returns an outdated cached result after the table changes.
