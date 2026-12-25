---
"@reddb-io/cli": patch
---

A long read that goes through a whole table row by row no longer holds up `UPDATE`, `DELETE` and `INSERT` statements on the same table while the server saves it (B-1114).
