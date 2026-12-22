---
"@reddb-io/cli": patch
---

Reduce CPU use for multi-row document inserts by encoding unscoped bodies once and preparing conflict fields only for statements with ON CONFLICT.
