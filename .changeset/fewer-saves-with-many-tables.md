---
"@reddb-io/cli": patch
---

Writes to many tables at the same time are saved less often. The memory kept for changed rows was counted as more than twice what it takes, and a save was often followed by a second one of the same rows.
