---
"@reddb-io/cli": patch
---

A replica no longer copies the whole database from its primary again and again when it cannot use the copy. If the copy needs a newer version of RedDB, the replica now stops after the first piece, keeps answering with the rows that it has, and reports `update_required` in `/replication/status` and once in its log. After other failures it waits longer each time, up to one hour, and deletes the unusable copy. (B-845)
