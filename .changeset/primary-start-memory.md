---
"@reddb-io/cli": patch
---

The start of a primary needs less memory: the rows of the log take no more room than in the server that was stopped, and the memory for the scan of a table is no longer reserved twice.
