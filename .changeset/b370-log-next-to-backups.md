---
"@reddb-io/cli": patch
---

A primary can be restored to a time between two backups (B-370). It stores its log next to the backups now (B-812). Before, the log went to a `wal` folder where the server was started, or to the top of the bucket, where two databases could overwrite each other's log.
