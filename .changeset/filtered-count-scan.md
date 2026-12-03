---
"@reddb-io/cli": patch
---

Preserve signed numeric literals across repeated queries on the same connection. Filtered aggregates on declared tables resolve column positions once per statement and create a temporary directory only when a batch spills to disk.
