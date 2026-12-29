---
"@reddb-io/cli": patch
---

The start after a crash reads its log faster: it looks each logged row up once, reads the log on one core and applies the rows of different collections on the others. It also saves in the middle of the log only when the rows no longer fit in memory, so a long log no longer adds a complete save to the start. (B-1136)
