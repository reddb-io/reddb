---
"@reddb-io/cli": patch
---

A long read of a table no longer holds up `UPDATE`, `DELETE` and `INSERT` statements on the same table while the server saves it (B-1114).
