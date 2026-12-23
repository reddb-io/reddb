---
"@reddb-io/cli": patch
---

Fix new replicas that could not start when the primary had more than a few megabytes of rows. The replica now fetches the first copy in pieces and checks it, and the primary needs much less memory while it sends it. Upgrade the primary and the replica, then `REDDB_GRPC_MAX_MESSAGE_BYTES` is no longer needed for a new replica. With an older version on one side, the first copy still has to fit in one message.
