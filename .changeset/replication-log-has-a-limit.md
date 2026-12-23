---
"@reddb-io/cli": patch
---

The replication log of a primary has one limit for its disk space.

- **New setting `storage.replication_log.max_bytes`, 4 GB by default.** It counts both copies of the log. Before, a replica that was away for a long time could fill the disk of the primary. Now a replica that needs more than the limit loses its place and gets a new copy of all data when it connects again. Set a higher value when that would take too long for you, or `0` for no limit.
- **The old fixed rules of 100,000 changes and 24 hours are gone.** They were applied after an online backup. Now a replica that is far behind keeps its place up to the limit.
- **A primary without replicas keeps at most 256 MB of the log.** Before, the log grew without end.
- **You can see who holds the log.** `GET /cluster/status` and `GET /replication/status` show its size and the replica, slot, fork or backup that is furthest behind. The primary logs a warning at 80% of the limit. Slots, forks and online backups are never cut off, so remove those that you no longer use.
- **A primary no longer reads its whole log into memory when it starts,** and writes go on while the log is cleaned up.
