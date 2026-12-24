---
"@reddb-io/cli": patch
---

An `INSERT` of several rows by a user who is logged in no longer locks the table while it waits for the disk. Such statements now share their disk writes when they run at the same time.
