---
"@reddb-io/cli": patch
---

When several clients load many rows at once, a checkpoint copies a whole table less often. A large `INSERT` now makes sure that its rows have room beside those of the other clients, and waits for the running checkpoint if they have none (B-969).
