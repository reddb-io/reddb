---
"@reddb-io/cli": patch
---

Two transactions that push a message with the same `DEDUP` key at the same time can no longer both succeed because a checkpoint ran in between.
