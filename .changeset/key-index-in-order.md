---
"@reddb-io/cli": patch
---

Faster loads into tables with a growing whole-number or UUIDv7 key: a checkpoint now changes the last pages of the key index instead of pages all over it. This applies to new tables and to new `HASH` and `BTREE` indexes. Existing tables stay as they are.
