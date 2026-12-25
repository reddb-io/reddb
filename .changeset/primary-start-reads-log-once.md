---
"@reddb-io/cli": patch
---

A primary starts faster. It read its replication log twice, field by field, and kept every record in memory; now it reads it once, through a buffer, and keeps none.
