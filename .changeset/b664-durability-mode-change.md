---
"@reddb-io/cli": patch
---

Keep every confirmed row when `durability.mode` changes while the server runs. After a change away from `strict`, a confirmed write could exist only in memory, so a crash lost it, and checkpoints failed until the next restart.
