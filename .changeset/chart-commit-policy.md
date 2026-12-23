---
"@reddb-io/cli": patch
---

**Helm chart 0.4.4:** `replication.commitAckN` and `replication.commitDeadlineMs` now work. Before, they set variables that the server doesn't read, and `commitPolicy: ack_n` kept the pods from starting.

- `commitPolicy: ack_n` with `commitAckN: 2` waits for two replicas. `commitPolicy: ack_n=2` still works.
- `commitDeadlineMs` is how long a write waits for the replicas. **If you already set it, it takes effect with this version,** also with `commitPolicy: quorum`. The default stays 5000.
- The chart refuses `commitAckN` with any other policy than `ack_n`, so remove it there before you upgrade. It also refuses a `commitPolicy` that the server doesn't support. One of them is `remote_wal`, which our example named: a primary with it refuses every write.
