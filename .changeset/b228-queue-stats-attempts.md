---
"@reddb-io/cli": patch
---

`SHOW STATS` and `red.stats` count a queue message as delivered from its first delivery on. They kept it as pending until the second one.
