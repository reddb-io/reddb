---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A checkpoint is no longer followed at once by a second one of next to no rows, for which every writer of the table waited too.
