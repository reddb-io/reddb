---
"@reddb-io/cli": patch
---

An `UPDATE` of one row that was confirmed during a checkpoint could be missing after a crash that came before the next checkpoint. The same could happen to changes that a server of a cluster had received from another one. Both are fixed (B-739).
