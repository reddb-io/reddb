---
"@reddb-io/cli": patch
---

A replica that is gone for good can be removed.

- **`DELETE /admin/replication/replicas/<id>` on the primary** forgets the replica. The replication log `data.rdb.logical.wal` then gets short at once, also when no other replica is left. Before, it kept every change for that replica.
- **The primary refuses** while the replica is connected or was seen less than a minute ago. The command needs an administrator without a tenant.
- **A removed replica can come back.** It goes on where it stopped if the log still has every change that it misses. Otherwise it copies the database again.
