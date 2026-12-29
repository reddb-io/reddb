---
"@reddb-io/cli": patch
---

Speed up the first time-window query after reopening a hypertable. RedDB reuses time bounds learned during recovery and avoids decoding entire rows when rebuilding the bounds from disk.
