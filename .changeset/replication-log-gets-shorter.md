---
"@reddb-io/cli": patch
---

The replication log of a primary gets shorter again while its replicas follow.

- **The log `data.rdb.logical.wal` no longer grows without end** when every replica has the newest changes. Before, the cleanup never started for a connected replica, and only a restart of the primary made the file small. Now it is made smaller each time when at least 64 MB can go.
- **A replica that is behind keeps its place.** The primary keeps every change that a replica still needs, also when it was away for a long time. The log then stays large until that replica has caught up.
- **After an upgrade, a large log shrinks by itself** once all replicas have caught up and new changes arrive. You don't need to do anything.
- **Writes go on while a large log is made smaller.** Before, a replica that came back after a long time could stop all writes of the primary for as long as the rest of the log was copied.
