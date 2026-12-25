---
"@reddb-io/cli": patch
---

An open transaction no longer makes a checkpoint copy a whole table. This happened when the transaction had replaced or deleted a row written since the last checkpoint, and writers waited for the copy.
