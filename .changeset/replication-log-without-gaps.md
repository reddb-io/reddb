---
"@reddb-io/cli": patch
---

The replication log of a primary no longer gets gaps.

- **After a full disk:** if the log can't be written, the server first adds what is missing and removes a record that was written only in part. Only then does it write anything newer. Before, newer records could follow the gap, and the replicas stopped with `stalled_gap` until you rebuilt them. A primary could also refuse to start with `wal record lsn ... is before segment end ...`.
- **With several clients:** a finished write is sent to the replicas only once. Before, a write could end with `replication publication is pending` because another client had already sent it.
- **When a replica disconnects during writes:** records are written in their order. Before, a newer record could overtake earlier ones. A client then got `replication publication is pending ... wal record lsn ... is before segment end ...`, although its row was stored. One client alone could get this error too.

**This doesn't repair a replica that has already stopped with `stalled_gap`.** Rebuild it from an empty folder.
