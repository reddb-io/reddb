---
"@reddb-io/cli": patch
---

Rows from the bulk frames and the streaming load are checked like any other row (B-1161). Rows stored before are not changed.
